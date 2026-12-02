namespace MqttZero.AspNetCore;

/// <summary>
/// 配置 MQTTZero Kestrel Block Buffer 池。
/// </summary>
public sealed class MqttZeroKestrelMemoryPoolOptions
{
    /// <summary>
    /// 获取或设置整个 Host 的 Kestrel 空闲缓存容量，单位为字节。
    /// </summary>
    public long IdleCacheCapacityBytes { get; set; } = 32L * 1024 * 1024;
}
