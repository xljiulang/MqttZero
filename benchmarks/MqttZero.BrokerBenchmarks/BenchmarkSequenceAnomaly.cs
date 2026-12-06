namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 描述一次 Benchmark 投递序号异常。
/// </summary>
internal sealed record BenchmarkSequenceAnomaly(
    int SubscriberIndex,
    long PreviousMaxSequence,
    long ReceivedSequence,
    long Shortfall,
    long PreviousMaxPublishTimestamp,
    long ReceivedPublishTimestamp,
    bool? PayloadPatternValid,
    bool IsDuplicate);
