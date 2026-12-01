using MqttZero.BrokerBenchmarks;
using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class RawMqttClientTests
{
    [Fact(Timeout = 30_000)]
    public async Task RawClientPublishesQosOneMessageToSubscriber()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber = broker.CreateRawClient();
        await using RawMqttClient publisher = broker.CreateRawClient();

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
            TestContext.Current.CancellationToken);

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
        await using RawMqttClient subscriber = broker.CreateRawClient();
        await using RawMqttClient publisher = broker.CreateRawClient();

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
            TestContext.Current.CancellationToken);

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
        await using RawMqttClient subscriber = broker.CreateRawClient();
        await using RawMqttClient publisher = broker.CreateRawClient();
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
            cancellationToken);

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
        await using RawMqttClient subscriber = broker.CreateRawClient();
        await using RawMqttClient publisher = broker.CreateRawClient();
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
            cancellationToken);
        await publisher.PublishAsync(
            "bench/qos2",
            new byte[32],
            MqttQualityOfServiceLevel.ExactlyOnce,
            cancellationToken);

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
        await using RawMqttClient subscriber = broker.CreateRawClient();
        await using RawMqttClient publisher = broker.CreateRawClient();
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
                cancellationToken);
        }

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 3,
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(3, subscriber.ReceivedMessageCount);
    }
}
