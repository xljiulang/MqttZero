using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientSessionLifecycleTests
{
    [Fact(Timeout = 30_000)]
    public async Task ConnectionDropFailsInflightWithoutReconnecting()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, sessionPresent: true, expectedFilter: null, cancellationToken);

        Task<MqttZeroClientPublishResult> publish = client
            .PublishAsync(
                CreateMessage("test/qos1", MqttQualityOfServiceLevel.AtLeastOnce),
                cancellationToken)
            .AsTask();
        _ = await transport.ReadAsync(
            MqttProtocolVersion.V500,
            TimeSpan.FromSeconds(5),
            cancellationToken);

        transport.Abort();

        await Assert.ThrowsAsync<MqttZeroClientException>(
            () => publish.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken));
        await WaitForStateAsync(client, MqttZeroClientState.Disconnected, cancellationToken);
        await Task.Delay(100, cancellationToken);
        Assert.Equal(1, transport.ConnectionCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task ManualConnectAfterDisconnectCreatesFreshConnection()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");

        await ConnectAsync(transport, client, sessionPresent: true, expectedFilter: null, cancellationToken);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
        Assert.Equal(MqttZeroClientState.Disconnected, client.State);

        await ConnectAsync(transport, client, sessionPresent: false, expectedFilter: null, cancellationToken);

        Assert.Equal(MqttZeroClientState.Connected, client.State);
        Assert.Equal(2, transport.ConnectionCount);
    }

    [Fact(Timeout = 30_000)]
    public async Task ManualConnectResubscribesDesiredFilters()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: "test/#",
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");

        await ConnectAsync(transport, client, sessionPresent: false, "test/#", cancellationToken);
        transport.Abort();
        await WaitForStateAsync(client, MqttZeroClientState.Disconnected, cancellationToken);

        await ConnectAsync(transport, client, sessionPresent: true, "test/#", cancellationToken);

        Assert.Equal(2, transport.ConnectionCount);
        Assert.Equal(MqttZeroClientState.Connected, client.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task ManualConnectResumesOnRealBrokerAndRestoresSubscription()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        AbortableTransport transport = new();
        await using ServiceProvider subscriberProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "subscriber",
            topicFilter: "test/resume",
            transport: transport,
            configureOptions: options =>
            {
                options.CleanStart = false;
                options.SessionExpiryInterval = TimeSpan.FromMinutes(1);
            });
        await using IMqttZeroClient subscriber = subscriberProvider.CreateClient("subscriber");
        MessageSink sink = subscriberProvider.GetRequiredService<MessageSink>();
        await subscriber.ConnectAsync(cancellationToken);

        await using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null);
        await using IMqttZeroClient publisher =
            publisherProvider.CreateClient("publisher");
        await publisher.ConnectAsync(cancellationToken);

        await transport.AbortAsync();
        await WaitForStateAsync(subscriber, MqttZeroClientState.Disconnected, cancellationToken);
        await subscriber.ConnectAsync(cancellationToken);

        await publisher.PublishAsync(
            CreateMessage("test/resume", MqttQualityOfServiceLevel.AtLeastOnce),
            cancellationToken);
        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal("test/resume", received.Topic);

        await publisher.DisconnectAsync(cancellationToken: cancellationToken);
        await subscriber.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private static async Task ConnectAsync(
        ScriptedClientTransport transport,
        IMqttZeroClient client,
        bool sessionPresent,
        string? expectedFilter,
        CancellationToken cancellationToken)
    {
        Task connecting = client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket
            {
                ReasonCode = MqttReasonCode.Success,
                SessionPresent = sessionPresent
            },
            MqttProtocolVersion.V500,
            cancellationToken);

        if (expectedFilter != null)
        {
            MqttSubscribePacket subscription = Assert.IsType<MqttSubscribePacket>(
                await transport.ReadAsync(
                    MqttProtocolVersion.V500,
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
            Assert.Single(subscription.Subscriptions);
            await transport.SendAsync(
                new MqttSubAckPacket
                {
                    PacketIdentifier = subscription.PacketIdentifier,
                    ReasonCodes = new byte[]
                    {
                        (byte)MqttQualityOfServiceLevel.AtLeastOnce
                    }
                },
                MqttProtocolVersion.V500,
                cancellationToken);
        }

        await connecting;
    }

    private static MqttZeroPublishMessage CreateMessage(
        string topic,
        MqttQualityOfServiceLevel qualityOfServiceLevel)
    {
        return new MqttZeroPublishMessage
        {
            Topic = topic,
            Payload = new ReadOnlySequence<byte>("payload"u8.ToArray()),
            QualityOfServiceLevel = qualityOfServiceLevel
        };
    }

    private static async Task WaitForStateAsync(
        IMqttZeroClient client,
        MqttZeroClientState expected,
        CancellationToken cancellationToken)
    {
        while (client.State != expected)
        {
            await Task.Delay(10, cancellationToken);
        }
    }
}
