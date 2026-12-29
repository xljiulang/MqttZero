namespace MqttZero.Client;

/// <summary>
/// 分配不重复的 MQTT 报文标识符。
/// </summary>
internal sealed class MqttZeroClientPacketIdentifierAllocator
{
    private readonly object _gate = new();
    private readonly HashSet<ushort> _inUse = [];
    private ushort _next = 1;

    /// <summary>
    /// 租用一个未使用的报文标识符。
    /// </summary>
    public ushort Allocate()
    {
        lock (_gate)
        {
            for (int index = 0; index < ushort.MaxValue; index++)
            {
                ushort candidate = _next;
                _next = candidate == ushort.MaxValue
                    ? (ushort)1
                    : (ushort)(candidate + 1);
                if (_inUse.Add(candidate))
                {
                    return candidate;
                }
            }

            throw new InvalidOperationException(
                "No MQTT packet identifiers are available.");
        }
    }

    /// <summary>
    /// 归还报文标识符。
    /// </summary>
    public void Release(ushort packetIdentifier)
    {
        lock (_gate)
        {
            _inUse.Remove(packetIdentifier);
        }
    }

    /// <summary>
    /// 清空全部正在使用的报文标识符。
    /// </summary>
    public void Clear()
    {
        lock (_gate)
        {
            _inUse.Clear();
        }
    }
}
