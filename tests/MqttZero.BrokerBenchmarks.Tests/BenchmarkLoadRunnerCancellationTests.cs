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
            stopToken: cancellation.Token,
            cancellationToken: cancellation.Token).AsTask();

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
            stopToken: cancellation.Token,
            cancellationToken: cancellation.Token);

        Assert.True(published > 0);
    }

    [Fact(Timeout = 10_000)]
    public async Task RunPublishersAsyncHonorsPublishInterval()
    {
        int published = 0;
        using CancellationTokenSource cancellation =
            CancellationTokenSource.CreateLinkedTokenSource(
                TestContext.Current.CancellationToken);
        cancellation.CancelAfter(TimeSpan.FromMilliseconds(140));

        await BenchmarkLoadRunner.RunPublishersAsync(
            [new FastPublishingClient()],
            [new byte[32]],
            MqttQualityOfServiceLevel.AtLeastOnce,
            () => false,
            () => 0,
            null,
            _ => { },
            () => Interlocked.Increment(ref published),
            () => 1,
            null,
            publishInterval: TimeSpan.FromMilliseconds(50),
            stopToken: cancellation.Token,
            cancellationToken: cancellation.Token);

        Assert.InRange(published, 1, 4);
    }

    [Fact(Timeout = 10_000)]
    public async Task RunPublishersAsyncFinishesInFlightPublishAfterWindowEnds()
    {
        HoldingPublishClient publisher = new();
        int published = 0;
        using CancellationTokenSource stop = new();
        using CancellationTokenSource publishToken =
            CancellationTokenSource.CreateLinkedTokenSource(
                TestContext.Current.CancellationToken);

        ValueTask<int> run = BenchmarkLoadRunner.RunPublishersAsync(
            [publisher],
            [new byte[32]],
            MqttQualityOfServiceLevel.ExactlyOnce,
            () => false,
            () => 0,
            null,
            _ => { },
            () => Interlocked.Increment(ref published),
            () => 1,
            null,
            stopToken: stop.Token,
            cancellationToken: publishToken.Token);

        await publisher.Started.WaitAsync(
            TimeSpan.FromSeconds(3),
            TestContext.Current.CancellationToken);
        stop.Cancel();
        Assert.False(run.IsCompleted);
        Assert.Equal(0, published);

        publisher.Release();
        int abandoned = await run.AsTask().WaitAsync(
            TimeSpan.FromSeconds(3),
            TestContext.Current.CancellationToken);

        Assert.Equal(0, abandoned);
        Assert.Equal(1, published);
        Assert.Equal(1, publisher.Starts);
    }

    [Fact(Timeout = 10_000)]
    public async Task RunPublishersAsyncReportsPublishAbandonedByTailBudget()
    {
        HoldingPublishClient publisher = new();
        int published = 0;
        using CancellationTokenSource stop = new();
        using CancellationTokenSource publishToken = new(
            TimeSpan.FromMilliseconds(300));

        ValueTask<int> run = BenchmarkLoadRunner.RunPublishersAsync(
            [publisher],
            [new byte[32]],
            MqttQualityOfServiceLevel.ExactlyOnce,
            () => false,
            () => 0,
            null,
            _ => { },
            () => Interlocked.Increment(ref published),
            () => 1,
            null,
            stopToken: stop.Token,
            cancellationToken: publishToken.Token);

        await publisher.Started.WaitAsync(
            TimeSpan.FromSeconds(3),
            TestContext.Current.CancellationToken);
        stop.Cancel();
        int abandoned = await run.AsTask().WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        Assert.Equal(1, abandoned);
        Assert.Equal(0, published);
        Assert.Equal(1, publisher.Starts);
    }

    [Fact(Timeout = 15_000)]
    public async Task RunFailsWhenMeasurementTailExceedsTheDrainBudget()
    {
        HangingClientFactory factory = new();
        BenchmarkRunOptions options = new(
            Subscribers: 1,
            Publishers: 1,
            Qos: 2,
            PayloadSize: 32,
            WarmupSeconds: 0,
            MeasurementSeconds: 1,
            MaxPendingMessages: 1024,
            ProtocolVersion: MqttProtocolVersion.V500);

        TimeoutException exception = await Assert.ThrowsAsync<TimeoutException>(
            () => BenchmarkLoadRunner.RunAsync(
                port: 1883,
                options,
                factory,
                drainTimeout: TimeSpan.FromMilliseconds(200),
                cancellationToken: TestContext.Current.CancellationToken)
                .AsTask());

        Assert.Contains(
            "tail",
            exception.Message,
            StringComparison.OrdinalIgnoreCase);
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
            uint? messageExpiryInterval = null,
            CancellationToken cancellationToken = default)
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

    private sealed class HoldingPublishClient : IBenchmarkMqttClient
    {
        private readonly TaskCompletionSource _started = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        private int _starts;

        public Task Started
        {
            get
            {
                return _started.Task;
            }
        }

        public int Starts
        {
            get
            {
                return Volatile.Read(ref _starts);
            }
        }

        public bool IsConnected => true;

        public BenchmarkDeliveryTracker Delivery { get; } = new();

        public long ReceivedMessageCount => 0;

        public long SentMessageCount => 0;

        public void Release()
        {
            _release.TrySetResult();
        }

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

        public async ValueTask PublishAsync(
            string topic,
            ReadOnlyMemory<byte> payload,
            MqttQualityOfServiceLevel qualityOfServiceLevel,
            uint? messageExpiryInterval = null,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.Increment(ref _starts) == 1)
            {
                _started.TrySetResult();
            }

            await _release.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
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

    private sealed class HangingClientFactory : IBenchmarkMqttClientFactory
    {
        public IBenchmarkMqttClient Create()
        {
            return new HangingClient();
        }
    }

    private sealed class HangingClient : IBenchmarkMqttClient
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
            uint? messageExpiryInterval = null,
            CancellationToken cancellationToken = default)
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
            uint? messageExpiryInterval = null,
            CancellationToken cancellationToken = default)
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
