namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class BenchmarkPublishingPolicyTests
{
    [Fact]
    public void PausesWhenFanoutBacklogExceedsPendingBudget()
    {
        Assert.False(
            BenchmarkLoadRunner.ShouldPause(
                publishedMessages: 10,
                receivedMessages: 900,
                subscribers: 100,
                maxPendingMessages: 100));
        Assert.True(
            BenchmarkLoadRunner.ShouldPause(
                publishedMessages: 11,
                receivedMessages: 999,
                subscribers: 100,
                maxPendingMessages: 100));
    }

    [Fact]
    public void ByteBudgetKeepsSmallPayloadsUnderTheMessageBudget()
    {
        Assert.False(
            BenchmarkLoadRunner.ShouldPauseByBytes(
                publishedMessages: 10,
                receivedMessages: 900,
                subscribers: 100,
                payloadSize: 32));
    }

    [Fact]
    public void ByteBudgetPausesLargePayloadsBeforeTheMessageBudget()
    {
        Assert.True(
            BenchmarkLoadRunner.ShouldPauseByBytes(
                publishedMessages: 100,
                receivedMessages: 0,
                subscribers: 100,
                payloadSize: 65536));
        Assert.False(
            BenchmarkLoadRunner.ShouldPauseByBytes(
                publishedMessages: 1,
                receivedMessages: 0,
                subscribers: 10,
                payloadSize: 65536));
    }

    [Fact]
    public void ByteBudgetHonorsACustomBudget()
    {
        Assert.True(
            BenchmarkLoadRunner.ShouldPauseByBytes(
                publishedMessages: 10,
                receivedMessages: 0,
                subscribers: 100,
                payloadSize: 65536,
                maxPendingBytes: 4L * 1024 * 1024));
        Assert.False(
            BenchmarkLoadRunner.ShouldPauseByBytes(
                publishedMessages: 10,
                receivedMessages: 0,
                subscribers: 100,
                payloadSize: 65536,
                maxPendingBytes: 64L * 1024 * 1024));
    }

    [Fact]
    public void DeliveryTrackerSignalsEveryReceivedMessage()
    {
        BenchmarkDeliveryTracker tracker = new();
        int signals = 0;
        tracker.OnDelivered = () => Interlocked.Increment(ref signals);

        tracker.OnMessageReceived(System.Buffers.ReadOnlySequence<byte>.Empty);
        tracker.OnMessageReceived(System.Buffers.ReadOnlySequence<byte>.Empty);

        Assert.Equal(2, Volatile.Read(ref signals));
        Assert.Equal(2, tracker.ReceivedMessages);
    }
}
