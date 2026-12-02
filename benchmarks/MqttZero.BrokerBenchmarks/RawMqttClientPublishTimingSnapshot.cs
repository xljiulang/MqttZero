namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// QoS 2 发布调用的分段耗时快照。
/// </summary>
internal sealed record RawMqttClientPublishTimingSnapshot(
    long Count,
    double LockWaitP50Microseconds,
    double LockWaitP95Microseconds,
    double LockWaitP99Microseconds,
    double WriteP50Microseconds,
    double WriteP95Microseconds,
    double WriteP99Microseconds,
    double AckWaitP50Microseconds,
    double AckWaitP95Microseconds,
    double AckWaitP99Microseconds,
    double TotalP50Microseconds,
    double TotalP95Microseconds,
    double TotalP99Microseconds);
