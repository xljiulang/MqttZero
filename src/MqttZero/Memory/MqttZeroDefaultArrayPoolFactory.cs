using System.Buffers;

namespace MqttZero.Memory;

/// <summary>
/// 返回系统共享数组池的默认工厂。
/// </summary>
internal sealed class MqttZeroDefaultArrayPoolFactory
    : IMqttZeroArrayPoolFactory
{
    /// <summary>
    /// 默认数组池实例。
    /// </summary>
    internal static readonly ArrayPool<byte> DefaultPool = ArrayPool<byte>.Shared;

    /// <inheritdoc/>
    public ArrayPool<byte> Create()
    {
        return DefaultPool;
    }
}
