using System.Buffers;

namespace MqttZero.Memory;

/// <summary>
/// 创建消息级数组缓冲池的工厂。
/// </summary>
public interface IMqttZeroArrayPoolFactory
{
    /// <summary>
    /// 创建一个数组缓冲池。
    /// </summary>
    /// <returns>数组缓冲池。</returns>
    ArrayPool<byte> Create();
}
