namespace MqttZero.AspNetCore;

/// <summary>
/// 配置 MQTTZero Kestrel MemoryPool 的最大缓冲块大小。
/// </summary>
public sealed class MqttZeroKestrelMemoryPoolOptions
{
    /// <summary>
    /// 默认最大缓冲块大小（64 KiB）。
    /// </summary>
    internal const int DefaultMaxBufferSizeBytes = 64 * 1024;

    /// <summary>
    /// 获取或设置自建池维护的最大块大小，单位为字节。
    /// 正数会向上归一化为 2 的幂，有效范围为 1 KiB 到 2 MiB。
    /// 更大的 MemoryPool 请求仍允许，并通过共享 ArrayPool 获取。
    /// </summary>
    public int MaxBufferSizeBytes { get; set; } = DefaultMaxBufferSizeBytes;
}
