using MqttZero.BrokerBenchmarks;
using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class RawMqttClientV311Tests
{
    [Theory(Timeout = 30_000)]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task V311ClientPublishesToV311Subscriber(int qos)
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        MqttQualityOfServiceLevel level = (MqttQualityOfServiceLevel)qos;
        await using RawMqttClient subscriber =
            broker.CreateRawClient(MqttProtocolVersion.V311);
        await using RawMqttClient publisher =
            broker.CreateRawClient(MqttProtocolVersion.V311);

        await subscriber.ConnectAsync(
            $"v311-subscriber-{qos}",
            TestContext.Current.CancellationToken);
        await subscriber.SubscribeAsync(
            "v311/topic",
            level,
            TestContext.Current.CancellationToken);
        await publisher.ConnectAsync(
            $"v311-publisher-{qos}",
            TestContext.Current.CancellationToken);
        await publisher.PublishAsync(
            "v311/topic",
            new byte[64],
            level,
            cancellationToken: TestContext.Current.CancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 1,
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        Assert.Equal(1, subscriber.ReceivedMessageCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task V5PublisherReachesV311Subscriber()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber =
            broker.CreateRawClient(MqttProtocolVersion.V311);
        await using RawMqttClient publisher =
            broker.CreateRawClient(MqttProtocolVersion.V500);

        await subscriber.ConnectAsync(
            "mixed-v311-subscriber",
            TestContext.Current.CancellationToken);
        await subscriber.SubscribeAsync(
            "mixed/topic",
            MqttQualityOfServiceLevel.AtLeastOnce,
            TestContext.Current.CancellationToken);
        await publisher.ConnectAsync(
            "mixed-v5-publisher",
            TestContext.Current.CancellationToken);
        await publisher.PublishAsync(
            "mixed/topic",
            new byte[64],
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: TestContext.Current.CancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 1,
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task V311PublisherReachesV5Subscriber()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient subscriber =
            broker.CreateRawClient(MqttProtocolVersion.V500);
        await using RawMqttClient publisher =
            broker.CreateRawClient(MqttProtocolVersion.V311);

        await subscriber.ConnectAsync(
            "mixed-v5-subscriber",
            TestContext.Current.CancellationToken);
        await subscriber.SubscribeAsync(
            "mixed/back",
            MqttQualityOfServiceLevel.AtLeastOnce,
            TestContext.Current.CancellationToken);
        await publisher.ConnectAsync(
            "mixed-v311-publisher",
            TestContext.Current.CancellationToken);
        await publisher.PublishAsync(
            "mixed/back",
            new byte[64],
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: TestContext.Current.CancellationToken);

        await TestBrokerHost.WaitUntilAsync(
            () => subscriber.ReceivedMessageCount == 1,
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task V311ClientRejectsMessageExpiry()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient publisher =
            broker.CreateRawClient(MqttProtocolVersion.V311);
        await publisher.ConnectAsync(
            "v311-expiry",
            TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<NotSupportedException>(
            async () => await publisher.PublishAsync(
                "v311/expiry",
                new byte[16],
                MqttQualityOfServiceLevel.AtLeastOnce,
                messageExpiryInterval: 30,
                cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public void UnknownProtocolVersionIsRejected()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new RawMqttClient(
                new RawMqttClientOptions
                {
                    Port = 1,
                    ProtocolVersion = MqttProtocolVersion.Unknown
                }));
    }
}
