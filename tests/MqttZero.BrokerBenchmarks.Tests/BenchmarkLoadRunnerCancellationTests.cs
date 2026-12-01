using MqttZero.BrokerBenchmarks;
using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class BenchmarkLoadRunnerCancellationTests
{
    [Fact(Timeout = 10_000)]
    public async Task RunPublishersAsyncStopsWhenCancelled()
    {
        List<IBenchmarkMqttClient> publishers =
        [
            new NeverPublishingClient(),
            new NeverPublishingClient()
        ];
        byte[][] payloads = [new byte[32]];
        int published = 0;
        using CancellationTokenSource cancellation = new(
            TimeSpan.FromSeconds(1));

        Task run = BenchmarkLoadRunner.RunPublishersAsync(
            publishers,
            payloads,
            MqttQualityOfServiceLevel.AtLeastOnce,
            () => false,
            () => 0,
            null,
            _ => { },
            () => Interlocked.Increment(ref published),
            () => 1,
            null,
            cancellation.Token).AsTask();

        await run.WaitAsync(
            TimeSpan.FromSeconds(3),
            TestContext.Current.CancellationToken);
        Assert.Equal(0, published);
    }

    [Fact(Timeout = 10_000)]
    public async Task RunPublishersAsyncPublishesWhenNotCancelled()
    {
        List<IBenchmarkMqttClient> publishers =
        [
            new FastPublishingClient(),
            new FastPublishingClient()
        ];
        byte[][] payloads = [new byte[32]];
        int published = 0;
        using CancellationTokenSource cancellation =
            CancellationTokenSource.CreateLinkedTokenSource(
                TestContext.Current.CancellationToken);
        cancellation.CancelAfter(TimeSpan.FromMilliseconds(300));

        await BenchmarkLoadRunner.RunPublishersAsync(
            publishers,
            payloads,
            MqttQualityOfServiceLevel.AtLeastOnce,
            () => false,
            () => 0,
            null,
            _ => { },
            () => Interlocked.Increment(ref published),
            () => 1,
            null,
            cancellation.Token);

        Assert.True(published > 0);
    }

    [Fact]
    public void AdvertisedDeliveriesUseOnlyCompletedPublishes()
    {
        Assert.Equal(
            119,
            BenchmarkLoadRunner.CalculateAdvertisedDeliveries(119, 1));
        Assert.Equal(
            238,
            BenchmarkLoadRunner.CalculateAdvertisedDeliveries(119, 2));
    }

    private sealed class NeverPublishingClient : IBenchmarkMqttClient
    {
        public bool IsConnected => true;

        public BenchmarkDeliveryTracker Delivery { get; } = new();

        public long ReceivedMessageCount => 0;

        public long SentMessageCount => 0;

        public ValueTask ConnectAsync(
            string clientId,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask SubscribeAsync(
            string topicFilter,
            MqttQualityOfServiceLevel qualityOfServiceLevel,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask PublishAsync(
            string topic,
            ReadOnlyMemory<byte> payload,
            MqttQualityOfServiceLevel qualityOfServiceLevel,
            CancellationToken cancellationToken,
            uint? messageExpiryInterval = null)
        {
            return new ValueTask(Task.Delay(
                Timeout.InfiniteTimeSpan,
                cancellationToken));
        }

        public ValueTask DisconnectAsync(CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FastPublishingClient : IBenchmarkMqttClient
    {
        public bool IsConnected => true;

        public BenchmarkDeliveryTracker Delivery { get; } = new();

        public long ReceivedMessageCount => 0;

        public long SentMessageCount => 0;

        public ValueTask ConnectAsync(
            string clientId,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask SubscribeAsync(
            string topicFilter,
            MqttQualityOfServiceLevel qualityOfServiceLevel,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask PublishAsync(
            string topic,
            ReadOnlyMemory<byte> payload,
            MqttQualityOfServiceLevel qualityOfServiceLevel,
            CancellationToken cancellationToken,
            uint? messageExpiryInterval = null)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask DisconnectAsync(CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            return ValueTask.CompletedTask;
        }
    }
}
