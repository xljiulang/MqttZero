namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// Describes the effective Kestrel transport memory pool.
/// </summary>
internal sealed record BenchmarkKestrelMemoryPoolInfo(
    bool Enabled,
    long IdleCacheCapacityBytes,
    int ArrayCount,
    int BlockSizeBytes);
