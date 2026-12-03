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
    /// 获取或设置 Kestrel Block 的固定大小，单位为字节；必须为 2 的幂且位于 1 KiB 到 1 MiB 之间。
    /// 该大小适用于所有块，包括在途租用和已归还的缓存块。
    /// </summary>
    public int BlockSizeBytes { get; set; } = DefaultBlockSizeBytes;

    /// <summary>
    /// 获取或设置已归还后保留复用的块数上限；只限制缓存保留量，在途租用不受此限制。
    /// </summary>
    public int MaxCachedBlockCount { get; set; } = 4096;
}
