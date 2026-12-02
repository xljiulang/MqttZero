namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 订阅端从读到 QoS 2 PUBLISH 到写出 PUBREC 的耗时分布。
/// </summary>
internal sealed record RawMqttClientQos2TurnaroundSnapshot(
    long Count,
    double P50Microseconds,
    double P95Microseconds,
    double P99Microseconds,
    double MaximumMicroseconds);
