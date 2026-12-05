namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 描述 Kestrel 传输缓冲池的有效配置。
/// </summary>
internal sealed record BenchmarkKestrelMemoryPoolInfo(
    bool Enabled,
    int MaxBufferSizeBytes,
    int PartitionCount,
    int BlocksPerPartition,
    int BucketCount,
    long MaxOwnedCapacityBytes);
