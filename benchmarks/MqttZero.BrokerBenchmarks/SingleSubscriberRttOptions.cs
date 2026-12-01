namespace MqttZero.BrokerBenchmarks;

internal sealed record SingleSubscriberRttOptions(
    int PayloadBytes,
    int WarmupMessages,
    int MeasuredMessages,
    int EventLoopShardCount = 0,
    TimeSpan Timeout = default)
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
        if (Timeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(Timeout),
                Timeout,
                "The RTT timeout cannot be negative.");
        }
    }
}
