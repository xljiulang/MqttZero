using MqttZero.Memory;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client;

/// <summary>
/// 跨连接存活的客户端协议会话状态。
/// </summary>
internal sealed class MqttZeroClientSession
{
    private readonly object _gate = new();
    private readonly Dictionary<ushort, MqttZeroClientInflightPublish> _inflight = [];
    private readonly HashSet<ushort> _inboundQos2 = [];
    private readonly MqttZeroClientPacketIdentifierSource _packetIdentifiers = new();
    private readonly MqttZeroBoundedObjectPool<MqttZeroClientAckWaiter> _waiterPool = new(2_048);
    private readonly MqttZeroBoundedObjectPool<MqttZeroClientInflightPublish> _publishPool = new(2_048);

    /// <summary>
    /// 获取或设置最近一次 CONNACK 报告的会话恢复状态。
    /// </summary>
    public bool SessionPresent { get; set; }

    /// <summary>
    /// 获取当前未完成的出站发布数。
    /// </summary>
    public int InflightCount
    {
        get
        {
            lock (_gate)
            {
                return _inflight.Count;
            }
        }
    }

    /// <summary>
    /// 租用一个已重置的确认等待器。
    /// </summary>
    /// <returns>确认等待器。</returns>
    public MqttZeroClientAckWaiter RentWaiter()
    {
        MqttZeroClientAckWaiter waiter = _waiterPool.TryRent(
            out MqttZeroClientAckWaiter? rented)
            ? rented
            : new MqttZeroClientAckWaiter();
        waiter.Reset();
        return waiter;
    }

    /// <summary>
    /// 归还确认等待器。
    /// </summary>
    /// <param name="waiter">确认等待器。</param>
    public void ReturnWaiter(MqttZeroClientAckWaiter waiter)
    {
        _waiterPool.Return(waiter);
    }

    /// <summary>
    /// 租用一条已重置的未完成发布条目。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="stage">握手阶段。</param>
    /// <param name="waiter">确认等待器。</param>
    /// <param name="nextWaiter">PUBREL 阶段等待器。</param>
    /// <returns>未完成发布条目。</returns>
    public MqttZeroClientInflightPublish RentPublish(
        ushort packetIdentifier,
        MqttZeroClientInflightStage stage,
        MqttZeroClientAckWaiter waiter,
        MqttZeroClientAckWaiter? nextWaiter = null)
    {
        MqttZeroClientInflightPublish entry =
            _publishPool.TryRent(out MqttZeroClientInflightPublish? rented)
                ? rented
                : new MqttZeroClientInflightPublish();
        entry.PacketIdentifier = packetIdentifier;
        entry.Stage = stage;
        entry.Waiter = waiter;
        entry.NextWaiter = nextWaiter;
        return entry;
    }

    /// <summary>
    /// 归还一条已不再被引用的未完成发布条目。
    /// </summary>
    /// <param name="entry">发布条目。</param>
    public void ReturnPublish(MqttZeroClientInflightPublish entry)
    {
        entry.Reset();
        _publishPool.Return(entry);
    }

    /// <summary>
    /// 租用一个报文标识符。
    /// </summary>
    /// <returns>报文标识符。</returns>
    public ushort RentPacketIdentifier()
    {
        return _packetIdentifiers.Rent();
    }

    /// <summary>
    /// 归还报文标识符。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    public void ReturnPacketIdentifier(ushort packetIdentifier)
    {
        _packetIdentifiers.Return(packetIdentifier);
    }

    /// <summary>
    /// 登记一条未完成的发布。
    /// </summary>
    /// <param name="entry">发布条目。</param>
    public void Register(MqttZeroClientInflightPublish entry)
    {
        lock (_gate)
        {
            _inflight[entry.PacketIdentifier] = entry;
        }
    }

    /// <summary>
    /// 尝试获取一条未完成的发布。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="entry">发布条目。</param>
    /// <returns>存在时为 <see langword="true"/>。</returns>
    public bool TryGet(
        ushort packetIdentifier,
        [NotNullWhen(true)] out MqttZeroClientInflightPublish? entry)
    {
        lock (_gate)
        {
            return _inflight.TryGetValue(packetIdentifier, out entry);
        }
    }

    /// <summary>
    /// 移除一条未完成的发布并归还报文标识符。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="entry">被移除的发布条目。</param>
    /// <returns>存在时为 <see langword="true"/>。</returns>
    public bool TryRemove(
        ushort packetIdentifier,
        [NotNullWhen(true)] out MqttZeroClientInflightPublish? entry)
    {
        lock (_gate)
        {
            if (!_inflight.Remove(packetIdentifier, out entry))
            {
                return false;
            }
        }

        _packetIdentifiers.Return(packetIdentifier);
        return true;
    }

    /// <summary>
    /// 把 QoS 2 发布从等待 PUBREC 转为等待 PUBCOMP。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="waiter">PUBREL 阶段等待器。</param>
    /// <returns>阶段匹配时为 <see langword="true"/>。</returns>
    public bool TryTransitionToPubComp(
        ushort packetIdentifier,
        MqttZeroClientAckWaiter waiter)
    {
        lock (_gate)
        {
            if (!_inflight.TryGetValue(
                packetIdentifier,
                out MqttZeroClientInflightPublish? entry) ||
                entry.Stage != MqttZeroClientInflightStage.AwaitPubRec)
            {
                return false;
            }

            entry.Stage = MqttZeroClientInflightStage.AwaitPubComp;
            entry.Waiter = waiter;
            waiter.Touch();
            return true;
        }
    }

    /// <summary>
    /// 仅当超时仍属于当前 waiter 时移除并失败该发布。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="expectedWaiter">预期 waiter。</param>
    /// <param name="version">预期 waiter 版本。</param>
    /// <param name="exception">超时异常。</param>
    /// <returns>超时生效时为 <see langword="true"/>。</returns>
    public bool TryTimeout(
        ushort packetIdentifier,
        MqttZeroClientAckWaiter expectedWaiter,
        int version,
        Exception exception)
    {
        MqttZeroClientInflightPublish? removedEntry;
        lock (_gate)
        {
            if (!_inflight.TryGetValue(
                packetIdentifier,
                out MqttZeroClientInflightPublish? entry) ||
                !ReferenceEquals(entry.Waiter, expectedWaiter) ||
                entry.Waiter.Version != version)
            {
                return false;
            }

            if (!_inflight.Remove(packetIdentifier, out removedEntry))
            {
                return false;
            }
        }

        _packetIdentifiers.Return(packetIdentifier);
        bool failed = expectedWaiter.TrySetException(version, exception);
        ReturnPublish(removedEntry);

        return failed;
    }

    /// <summary>
    /// 获取按报文标识符升序排列的发布快照。
    /// </summary>
    /// <returns>发布快照。</returns>
    public MqttZeroClientInflightPublish[] Snapshot()
    {
        lock (_gate)
        {
            MqttZeroClientInflightPublish[] entries = [.. _inflight.Values];
            Array.Sort(entries, static (left, right) =>
                left.PacketIdentifier.CompareTo(right.PacketIdentifier));
            return entries;
        }
    }

    /// <summary>
    /// 以指定异常结束全部未完成的发布。
    /// </summary>
    /// <param name="exception">失败原因。</param>
    public void FailAll(Exception exception)
    {
        MqttZeroClientInflightPublish[] entries;
        lock (_gate)
        {
            entries = [.. _inflight.Values];
            _inflight.Clear();
        }

        foreach (MqttZeroClientInflightPublish entry in entries)
        {
            entry.Waiter.TrySetException(entry.Waiter.Version, exception);
            _packetIdentifiers.Return(entry.PacketIdentifier);
            ReturnPublish(entry);
        }
    }

    /// <summary>
    /// 会话未恢复时重置协议状态。
    /// </summary>
    /// <param name="exception">未完成发布的失败原因。</param>
    public void ResetState(Exception exception)
    {
        FailAll(exception);
        lock (_gate)
        {
            _inboundQos2.Clear();
        }

        _packetIdentifiers.Clear();
    }

    /// <summary>
    /// 登记入站 QoS 2 报文标识符。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <returns>首次出现时为 <see langword="true"/>。</returns>
    public bool TryRegisterInboundQos2(ushort packetIdentifier)
    {
        lock (_gate)
        {
            return _inboundQos2.Add(packetIdentifier);
        }
    }

    /// <summary>
    /// 移除入站 QoS 2 报文标识符。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    public void RemoveInboundQos2(ushort packetIdentifier)
    {
        lock (_gate)
        {
            _inboundQos2.Remove(packetIdentifier);
        }
    }
}
