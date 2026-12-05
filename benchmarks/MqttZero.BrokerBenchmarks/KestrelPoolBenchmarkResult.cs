namespace MqttZero.BrokerBenchmarks;

/// <summary>描述 Kestrel 自建池与 Shared 的热路径比较结果。</summary>
internal sealed record KestrelPoolBenchmarkResult(
    int PayloadSize,
    int Threads,
    int IterationsPerThread,
    int WarmupIterationsPerThread,
    int Rounds,
    double CustomNanosecondsPerOperation,
    double SharedNanosecondsPerOperation,
    double ThroughputRatio,
    long CustomAllocatedBytes,
    long SharedAllocatedBytes,
    bool Passed);
