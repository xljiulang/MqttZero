namespace MqttZero.BrokerBenchmarks;

internal sealed record SingleSubscriberRttResult(
    int PayloadBytes,
    int WarmupMessages,
    int MeasuredMessages,
    int ReceivedPublishes,
    bool Complete,
    long MissingMessages,
    long DuplicateMessages,
    long SequenceRegressions,
    double AverageLatencyMicroseconds,
    double LatencyP50Microseconds,
    double LatencyP95Microseconds,
    double LatencyP99Microseconds,
    long AllocatedBytes,
    string? FailureReason = null);
