namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 描述固定 Kestrel 缓冲池的 CPU Partition 和容量。
/// </summary>
internal static class MqttZeroKestrelPoolLayout
{
    /// <summary>每个 Partition 固定缓存的块数。</summary>
    internal const int BlocksPerPartition = 32;

    /// <summary>CPU Partition 数。</summary>
    internal static int PartitionCount { get; } = Math.Max(1, Environment.ProcessorCount);

    /// <summary>固定布局的最大缓存容量。</summary>
    internal static long MaximumCachedCapacityBytes { get; } = MqttZeroKestrelBlockSizeMap.TotalBucketBytes * PartitionCount * BlocksPerPartition;
}
