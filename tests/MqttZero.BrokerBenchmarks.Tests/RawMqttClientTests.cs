using MqttZero.BrokerBenchmarks;
using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class RawMqttClientTests
{
    [Fact(Timeout = 30_000)]
    public async Task RawClientPublishesQosOneMessageToSubscriber()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber = broker.CreateRawClient(MqttProtocolVersion.V500);
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);

        await subscriber.ConnectAsync(
            "raw-subscriber",
            TestContext.Current.CancellationToken);
        await subscriber.SubscribeAsync(
            "bench/topic",
            MqttQualityOfServiceLevel.AtLeastOnce,
            TestContext.Current.CancellationToken);
        await publisher.ConnectAsync(
            "raw-publisher",
            TestContext.Current.CancellationToken);

        await publisher.PublishAsync(
            "bench/topic",
            new byte[64],
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: TestContext.Current.CancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 1,
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        Assert.Equal(1, subscriber.ReceivedMessageCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientPublishesQosZeroMessageToSubscriber()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber = broker.CreateRawClient(MqttProtocolVersion.V500);
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);

        await subscriber.ConnectAsync(
            "raw-qos0-subscriber",
            TestContext.Current.CancellationToken);
        await subscriber.SubscribeAsync(
            "bench/topic",
            MqttQualityOfServiceLevel.AtMostOnce,
            TestContext.Current.CancellationToken);
        await publisher.ConnectAsync(
            "raw-qos0-publisher",
            TestContext.Current.CancellationToken);

        await publisher.PublishAsync(
            "bench/topic",
            new byte[32],
            MqttQualityOfServiceLevel.AtMostOnce,
            cancellationToken: TestContext.Current.CancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 1,
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        Assert.Equal(1, subscriber.ReceivedMessageCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientPublishesQosTwoMessageToSubscriber()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber = broker.CreateRawClient(MqttProtocolVersion.V500);
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        await subscriber.ConnectAsync(
            "raw-qos2-subscriber",
            cancellationToken);
        await subscriber.SubscribeAsync(
            "bench/qos2",
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken);
        await publisher.ConnectAsync(
            "raw-qos2-publisher",
            cancellationToken);

        await publisher.PublishAsync(
            "bench/qos2",
            new byte[64],
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken: cancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 1,
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(1, subscriber.ReceivedMessageCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientPublishesTwoQosTwoMessages()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber = broker.CreateRawClient(MqttProtocolVersion.V500);
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        await subscriber.ConnectAsync(
            "raw-qos2-two-subscriber",
            cancellationToken);
        await subscriber.SubscribeAsync(
            "bench/qos2",
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken);
        await publisher.ConnectAsync(
            "raw-qos2-two-publisher",
            cancellationToken);

        await publisher.PublishAsync(
            "bench/qos2",
            new byte[32],
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken: cancellationToken);
        await publisher.PublishAsync(
            "bench/qos2",
            new byte[32],
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken: cancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 2,
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(2, subscriber.ReceivedMessageCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientCompletesThreeQosTwoPublishesInOrder()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber = broker.CreateRawClient(MqttProtocolVersion.V500);
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        await subscriber.ConnectAsync(
            "raw-qos2-order-subscriber",
            cancellationToken);
        await subscriber.SubscribeAsync(
            "bench/qos2",
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken);
        await publisher.ConnectAsync(
            "raw-qos2-order-publisher",
            cancellationToken);

        for (int index = 0; index < 3; index++)
        {
            await publisher.PublishAsync(
                "bench/qos2",
                new byte[32],
                MqttQualityOfServiceLevel.ExactlyOnce,
                cancellationToken: cancellationToken);
        }

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 3,
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(3, subscriber.ReceivedMessageCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientRecordsQosOneAcknowledgementTiming()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient publisher =
            broker.CreateRawClient(MqttProtocolVersion.V500, trackAcknowledgementTiming: true);
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        await publisher.ConnectAsync(
            "raw-timing-publisher",
            cancellationToken);
        await publisher.PublishAsync(
            "bench/timing",
            new byte[32],
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        RawMqttClientAcknowledgementTimingSnapshot timing =
            Assert.IsType<RawMqttClientAcknowledgementTimingSnapshot>(
                publisher.GetAcknowledgementTimingSnapshot());
        Assert.Equal(1, timing.Count);
        Assert.True(timing.WriteP50Microseconds >= 0);
        Assert.True(timing.AckP50Microseconds >= 0);
        Assert.True(timing.ResumeP50Microseconds >= 0);
        Assert.True(
            timing.MaximumResumeMicroseconds >=
            timing.ResumeP50Microseconds);
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientRecordsQosTwoSubscriberTurnaround()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber = broker.CreateRawClient(MqttProtocolVersion.V500);
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);
        using MqttZeroLatencyHistogram histogram = new();
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        subscriber.AttachQos2Turnaround(histogram);

        await subscriber.ConnectAsync("raw-turnaround-subscriber", cancellationToken);
        await subscriber.SubscribeAsync(
            "bench/turnaround",
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken);
        await publisher.ConnectAsync("raw-turnaround-publisher", cancellationToken);
        await publisher.PublishAsync(
            "bench/turnaround",
            new byte[32],
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken: cancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.GetQos2TurnaroundSnapshot() is { Count: 1 },
            TimeSpan.FromSeconds(5),
            cancellationToken);
        RawMqttClientQos2TurnaroundSnapshot snapshot =
            Assert.IsType<RawMqttClientQos2TurnaroundSnapshot>(
                subscriber.GetQos2TurnaroundSnapshot());
        Assert.Equal(1, snapshot.Count);
        Assert.True(snapshot.P50Microseconds >= 0);

        subscriber.AttachQos2Turnaround(null);
        Assert.Null(subscriber.GetQos2TurnaroundSnapshot());
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientRecordsQosTwoPublishTiming()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);
        using RawMqttClientPublishTiming timing = new();
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        publisher.AttachPublishTiming(timing);

        await publisher.ConnectAsync("raw-publish-timing", cancellationToken);
        await publisher.PublishAsync(
            "bench/publish-timing",
            new byte[32],
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken: cancellationToken);

        RawMqttClientPublishTimingSnapshot snapshot =
            Assert.IsType<RawMqttClientPublishTimingSnapshot>(
                timing.GetSnapshot());
        Assert.Equal(1, snapshot.Count);
        Assert.True(snapshot.LockWaitP50Microseconds >= 0);
        Assert.True(snapshot.WriteP50Microseconds >= 0);
        Assert.True(snapshot.AckWaitP50Microseconds >= 0);
        Assert.True(
            snapshot.TotalP50Microseconds >=
            snapshot.AckWaitP50Microseconds);
    }

    [Fact(Timeout = 30_000)]
    public async Task RawClientLeavesAcknowledgementTimingDisabledByDefault()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient publisher = broker.CreateRawClient(MqttProtocolVersion.V500);
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;

        await publisher.ConnectAsync(
            "raw-timing-disabled-publisher",
            cancellationToken);
        await publisher.PublishAsync(
            "bench/timing",
            new byte[32],
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        Assert.Null(publisher.GetAcknowledgementTimingSnapshot());
    }

    [Fact(Timeout = 30_000)]
    public async Task LoadRunnerReportsRawClientAcknowledgementTiming()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        BenchmarkRunOptions options = new(
            Subscribers: 1,
            Publishers: 1,
            Qos: 1,
            PayloadSize: 32,
            WarmupSeconds: 0,
            MeasurementSeconds: 1,
            MaxPendingMessages: 1024,
            ProtocolVersion: MqttProtocolVersion.V500);

        BrokerBenchmarkResult result = await BenchmarkLoadRunner.RunAsync(
            broker.Port,
            options,
            new BenchmarkMqttClientFactory(
                broker.Port,
                MqttProtocolVersion.V500,
                trackAcknowledgementTiming: true),
            cancellationToken: TestContext.Current.CancellationToken);

        RawMqttClientAcknowledgementTimingSnapshot timing =
            Assert.IsType<RawMqttClientAcknowledgementTimingSnapshot>(
                result.ClientAcknowledgementTiming);
        Assert.True(timing.Count > 0);
    }
}
