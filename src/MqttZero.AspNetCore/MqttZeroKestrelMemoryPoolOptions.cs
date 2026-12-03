namespace MqttZero.AspNetCore;

/// <summary>
/// 配置 MQTTZero Kestrel Block Buffer 池。
/// </summary>
public sealed class MqttZeroKestrelMemoryPoolOptions
{
    /// <summary>
    /// 默认块大小（8 KiB）。
    /// </summary>
    internal const int DefaultBlockSizeBytes = 8 * 1024;

    /// <summary>
    /// 获取或设置整个 Host 的 Kestrel 空闲缓存容量，单位为字节。
    /// </summary>
    public long IdleCacheCapacityBytes { get; set; } = 32L * 1024 * 1024;

    /// <summary>
    /// 获取或设置 Kestrel Block 的固定大小，单位为字节；必须为 2 的幂且位于 1 KiB 到 1 MiB 之间。
    /// </summary>
    public int BlockSizeBytes { get; set; } = DefaultBlockSizeBytes;
}
