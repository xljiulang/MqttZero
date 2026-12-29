using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks;

internal sealed record BenchmarkRunOptions(
    int Subscribers,
    int Publishers,
    int Qos,
    int PayloadSize,
    int WarmupSeconds,
    int MeasurementSeconds,
    int MaxPendingMessages,
    MqttProtocolVersion ProtocolVersion,
    int MessageExpirySeconds = 0,
    int SubscriberDelayMicroseconds = 0,
    long MaxPendingBytes = BenchmarkLoadRunner.DefaultMaxPendingBytes,
    int PublishIntervalMilliseconds = 0,
    bool VerifyPayloadPattern = false,
    int TargetPacketSize = 0,
    int IdleConnections = 0);
