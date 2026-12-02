namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class SingleSubscriberRttRunnerTests
{
    [Fact(Timeout = 30_000)]
    public async Task InMemoryBrokerCompletesOrderedQosOneRoundTrips()
    {
        SingleSubscriberRttResult result =
            await SingleSubscriberRttRunner.RunAsync(
                new SingleSubscriberRttOptions(
                    PayloadBytes: 32,
                    WarmupMessages: 20,
                    MeasuredMessages: 200),
                TestContext.Current.CancellationToken);

        Assert.True(result.Complete);
        Assert.Equal(200, result.MeasuredMessages);
        Assert.Equal(200, result.ReceivedPublishes);
        Assert.Equal(0, result.MissingMessages);
        Assert.Equal(0, result.DuplicateMessages);
        Assert.Equal(0, result.SequenceRegressions);
        Assert.True(result.LatencyP50Microseconds > 0);
        Assert.True(
            result.LatencyP99Microseconds >=
            result.LatencyP50Microseconds);
        Assert.True(result.AllocatedBytes > 0);
    }

    [Fact]
    public async Task CanceledRunStopsBeforeStartingTheBroker()
    {
        using CancellationTokenSource cancellation = new();
        await cancellation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await SingleSubscriberRttRunner.RunAsync(
                new SingleSubscriberRttOptions(
                    PayloadBytes: 32,
                    WarmupMessages: 0,
                    MeasuredMessages: 1),
                cancellation.Token));
    }

    [Fact]
    public void OptionsRejectPayloadsWithoutTheDeliveryEnvelope()
    {
        SingleSubscriberRttOptions options = new(
            PayloadBytes: BenchmarkDeliveryEnvelope.HeaderLength - 1,
            WarmupMessages: 0,
            MeasuredMessages: 1);

        Assert.Throws<ArgumentOutOfRangeException>(
            options.Validate);
    }

    [Fact(Timeout = 30_000)]
    public async Task TimedOutRunReturnsAnIncompleteResult()
    {
        SingleSubscriberRttResult result =
            await SingleSubscriberRttRunner.RunAsync(
                new SingleSubscriberRttOptions(
                    PayloadBytes: 32,
                    WarmupMessages: 0,
                    MeasuredMessages: 50_000,
                    Timeout: TimeSpan.FromMilliseconds(1)),
                TestContext.Current.CancellationToken);

        Assert.False(result.Complete);
        Assert.Contains(
            "timeout",
            result.FailureReason,
            StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void OptionsRejectNegativeTimeout()
    {
        SingleSubscriberRttOptions options = new(
            PayloadBytes: 32,
            WarmupMessages: 0,
            MeasuredMessages: 1,
            Timeout: TimeSpan.FromMilliseconds(-1));

        Assert.Throws<ArgumentOutOfRangeException>(
            options.Validate);
    }
}
