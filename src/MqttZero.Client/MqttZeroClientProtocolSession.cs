using MqttZero.Memory;
using MqttZero.Protocol;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client;

/// <summary>
/// 跨连接存活的客户端协议会话状态。
/// </summary>
internal sealed class MqttZeroClientProtocolSession
{
    private readonly object _gate = new();
    private readonly MqttZeroPacketMap<MqttZeroClientInflightPublishEntry> _inflight = new();
    private readonly HashSet<ushort> _inboundQos2 = [];
    private readonly MqttZeroClientPacketIdentifierAllocator _packetIdentifiers = new();
    private readonly MqttZeroBoundedObjectPool<MqttZeroClientAcknowledgementWaiter> _waiterPool = new(2_048);
    private readonly MqttZeroBoundedObjectPool<MqttZeroClientInflightPublishEntry> _publishPool = new(2_048);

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
    public MqttZeroClientAcknowledgementWaiter RentWaiter()
    {
        MqttZeroClientAcknowledgementWaiter waiter = _waiterPool.TryRent(
            out MqttZeroClientAcknowledgementWaiter? rented)
            ? rented
            : new MqttZeroClientAcknowledgementWaiter();
        waiter.Reset();
        return waiter;
    }

    /// <summary>
    /// 归还确认等待器。
    /// </summary>
    /// <param name="waiter">确认等待器。</param>
    public void ReturnWaiter(MqttZeroClientAcknowledgementWaiter waiter)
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
    public MqttZeroClientInflightPublishEntry RentPublish(
        ushort packetIdentifier,
        MqttZeroPublishAcknowledgementStage stage,
        MqttZeroClientAcknowledgementWaiter waiter,
        MqttZeroClientAcknowledgementWaiter? nextWaiter = null)
    {
        MqttZeroClientInflightPublishEntry entry =
            _publishPool.TryRent(out MqttZeroClientInflightPublishEntry? rented)
                ? rented
                : new MqttZeroClientInflightPublishEntry();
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
    public void ReturnPublish(MqttZeroClientInflightPublishEntry entry)
    {
        entry.Reset();
        _publishPool.Return(entry);
    }

    /// <summary>
    /// 租用一个报文标识符。
    /// </summary>
    /// <returns>报文标识符。</returns>
    public ushort AllocatePacketIdentifier()
    {
        return _packetIdentifiers.Allocate();
    }

    /// <summary>
    /// 归还报文标识符。
    /// </summary>
    /// <param name="packetIdentifier">报文标识符。</param>
    public void ReleasePacketIdentifier(ushort packetIdentifier)
    {
        _packetIdentifiers.Release(packetIdentifier);
    }

    /// <summary>
    /// 登记一条未完成的发布。
    /// </summary>
    /// <param name="entry">发布条目。</param>
    public void Register(MqttZeroClientInflightPublishEntry entry)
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
        [NotNullWhen(true)] out MqttZeroClientInflightPublishEntry? entry)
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
        [NotNullWhen(true)] out MqttZeroClientInflightPublishEntry? entry)
    {
        lock (_gate)
        {
            if (!_inflight.Remove(packetIdentifier, out entry))
            {
                return false;
            }
        }

        _packetIdentifiers.Release(packetIdentifier);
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
        MqttZeroClientAcknowledgementWaiter waiter)
    {
        lock (_gate)
        {
            if (!_inflight.TryGetValue(
                packetIdentifier,
                out MqttZeroClientInflightPublishEntry? entry) ||
                entry.Stage != MqttZeroPublishAcknowledgementStage.AwaitPubRec)
            {
                return false;
            }

            entry.Stage = MqttZeroPublishAcknowledgementStage.AwaitPubComp;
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
        MqttZeroClientAcknowledgementWaiter expectedWaiter,
        int version,
        Exception exception)
    {
        MqttZeroClientInflightPublishEntry? removedEntry;
        lock (_gate)
        {
            if (!_inflight.TryGetValue(
                packetIdentifier,
                out MqttZeroClientInflightPublishEntry? entry) ||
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

        _packetIdentifiers.Release(packetIdentifier);
        bool failed = expectedWaiter.TrySetException(version, exception);
        ReturnPublish(removedEntry);

        return failed;
    }

    /// <summary>
    /// 获取按报文标识符升序排列的发布快照。
    /// </summary>
    /// <returns>发布快照。</returns>
    public MqttZeroClientInflightPublishEntry[] Snapshot()
    {
        lock (_gate)
        {
            MqttZeroClientInflightPublishEntry[] entries = [.. _inflight.Values];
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
        MqttZeroClientInflightPublishEntry[] entries;
        lock (_gate)
        {
            entries = [.. _inflight.Values];
            _inflight.Clear();
        }

        foreach (MqttZeroClientInflightPublishEntry entry in entries)
        {
            entry.Waiter.TrySetException(entry.Waiter.Version, exception);
            _packetIdentifiers.Release(entry.PacketIdentifier);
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
