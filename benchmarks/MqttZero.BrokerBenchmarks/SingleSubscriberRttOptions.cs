namespace MqttZero.BrokerBenchmarks;

internal sealed record SingleSubscriberRttOptions(
    int PayloadBytes,
    int WarmupMessages,
    int MeasuredMessages,
    int EventLoopShardCount = 0)
{
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(
            PayloadBytes,
            BenchmarkDeliveryEnvelope.HeaderLength);
        ArgumentOutOfRangeException.ThrowIfNegative(WarmupMessages);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            MeasuredMessages);
        ArgumentOutOfRangeException.ThrowIfNegative(
            EventLoopShardCount);
    }
}
