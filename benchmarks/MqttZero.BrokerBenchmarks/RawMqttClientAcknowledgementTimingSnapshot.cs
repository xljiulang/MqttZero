namespace MqttZero.BrokerBenchmarks;

internal sealed record RawMqttClientAcknowledgementTimingSnapshot(
    long Count,
    double WriteP50Microseconds,
    double WriteP95Microseconds,
    double WriteP99Microseconds,
    double AckP50Microseconds,
    double AckP95Microseconds,
    double AckP99Microseconds,
    double ResumeP50Microseconds,
    double ResumeP95Microseconds,
    double ResumeP99Microseconds,
    double MaximumResumeMicroseconds);
