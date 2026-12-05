namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 持有进程级 Kestrel 缓冲池。
/// </summary>
internal static class MqttZeroKestrelPoolHolder
{
    private static readonly object SyncRoot = new();
    private static MqttZeroKestrelBlockBufferPool? PoolInstance;

    /// <summary>
    /// 获取归一化布局对应的唯一缓冲池。
    /// </summary>
    /// <param name="layout">归一化后的池布局。</param>
    /// <returns>进程级唯一缓冲池。</returns>
    internal static MqttZeroKestrelBlockBufferPool GetOrCreate(
        MqttZeroKestrelPoolLayout layout)
    {
        ArgumentNullException.ThrowIfNull(layout);
        lock (SyncRoot)
        {
            if (PoolInstance == null)
            {
                PoolInstance = new MqttZeroKestrelBlockBufferPool(layout);
                return PoolInstance;
            }

            if (PoolInstance.MaxBufferSize != layout.MaxBufferSize)
            {
                throw new InvalidOperationException(
                    "The process-wide MQTTZero Kestrel buffer pool is already initialized with a different MaxBufferSizeBytes value.");
            }

            return PoolInstance;
        }
    }
}
