namespace MqttZero.BrokerBenchmarks;

internal sealed class BrokerBenchmarkResult
{
    public int TargetPacketSize { get; init; }

    public int EncodedPacketSize { get; init; }

    public long PublishedMessages { get; init; }

    public int Publishers { get; init; } = 1;

    public int IdleConnections { get; init; }

    public long ReceivedMessages { get; init; }

    public long FailedOperations { get; init; }

    public long WarmupPublishedMessages { get; init; }

    public long WarmupReceivedMessages { get; init; }

    public long MeasurementReceivedMessages { get; init; }

    /// <summary>
    /// 获取测量窗口内写出的 PUBLISH 数量，仅用于诊断写出行与完成行是否一致。
    /// </summary>
    public long MeasurementSentMessages { get; init; }

    public double PublishWindowThroughputPerSecond { get; init; }

    public double EndToEndThroughputPerSecond { get; init; }

    public double PublishCallLatencyP50Microseconds { get; init; }

    public double PublishCallLatencyP95Microseconds { get; init; }

    public double PublishCallLatencyP99Microseconds { get; init; }

    public double PublishCallLatencyMaxMicroseconds { get; init; }

    public double DeliveryLatencyP50Microseconds { get; init; }

    public double DeliveryLatencyP95Microseconds { get; init; }

    public double DeliveryLatencyP99Microseconds { get; init; }

    public double DeliveryLatencyMaxMicroseconds { get; init; }

    public long SequenceRegressions { get; init; }

    public long DuplicateDeliveryMessages { get; init; }

    public long MissingDeliveryMessages { get; init; }

    public long UnsequencedDeliveryMessages { get; init; }

    /// <summary>
    /// 获取前 8 个序号异常样本，仅用于诊断。
    /// </summary>
    public IReadOnlyList<BenchmarkSequenceAnomaly> SequenceAnomalies
    {
        get;
        init;
    } = [];

    public required BenchmarkLoadObservation LoadObservation { get; init; }

    public double ConnectionSetupMilliseconds { get; init; }

    public double WarmupMilliseconds { get; init; }

    public double MeasurementMilliseconds { get; init; }

    public double WarmupDrainMilliseconds { get; init; }

    public double MeasurementDrainMilliseconds { get; init; }

    public double DrainRatio { get; init; }

    public string? FirstError { get; init; }

    /// <summary>
    /// 获取 Raw Publisher 的 QoS1 发布确认分段耗时。
    /// </summary>
    public RawMqttClientAcknowledgementTimingSnapshot?
        ClientAcknowledgementTiming
    { get; init; }

    /// <summary>
    /// 获取订阅端读到 QoS 2 PUBLISH 到写出 PUBREC 的耗时分布。
    /// </summary>
    public RawMqttClientQos2TurnaroundSnapshot?
        ClientQos2TurnaroundTiming
    { get; init; }

    /// <summary>
    /// 获取发布端 QoS 2 发布调用的分段耗时。
    /// </summary>
    public RawMqttClientPublishTimingSnapshot?
        ClientQos2PublishTiming
    { get; init; }
}
