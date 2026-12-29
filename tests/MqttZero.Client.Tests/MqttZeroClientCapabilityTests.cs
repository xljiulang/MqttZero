using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Client.Transport;
using MqttZero.Protocol;
using System.Buffers;
using System.IO.Pipelines;
using System.Text;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientCapabilityTests
{
    [Fact(Timeout = 10_000)]
    public async Task AuthPacketDuringConnectFailsWithoutWaitingForTimeout()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport,
            configureOptions: options =>
                options.ConnectTimeout = TimeSpan.FromSeconds(30));
        await using IMqttZeroClient client = provider.CreateClient("edge");

        Task connecting = client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendRawAsync(
            new byte[] { 0xF0, 0x00 },
            cancellationToken);

        await Assert.ThrowsAsync<MqttZeroClientConnectException>(
            () => connecting.WaitAsync(
                TimeSpan.FromSeconds(1),
                cancellationToken));
        Assert.Equal(MqttZeroClientState.Disconnected, client.State);
    }

    [Fact(Timeout = 10_000)]
    public async Task AuthPacketAfterConnectSendsBadAuthenticationMethod()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            cancellationToken: cancellationToken);

        await transport.SendRawAsync(
            new byte[] { 0xF0, 0x00 },
            cancellationToken);
        await WaitForStateAsync(
            client,
            MqttZeroClientState.Disconnected,
            cancellationToken);
        MqttDisconnectPacket disconnect =
            Assert.IsType<MqttDisconnectPacket>(
                await transport.ReadAsync(
                    MqttProtocolVersion.V500,
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
        Assert.Equal(MqttReasonCode.BadAuthenticationMethod, disconnect.ReasonCode);
    }

    [Fact]
    public void RejectsSharedSubscriptionWithNoLocalDuringRegistration()
    {
        Assert.Throws<ArgumentException>(() =>
            ClientTestHost.Build(
                1883,
                MqttProtocolVersion.V500,
                topicFilter: null,
                configure: builder => builder.AddMessageHandler<SinkHandler>(
                    "$share/group/topic",
                    noLocal: true)));
    }

    [Fact(Timeout = 10_000)]
    public async Task RejectsInvalidUtf16PublishTopicBeforeWriting()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            cancellationToken: cancellationToken);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = $"invalid-{(char)0xD800}",
                    Payload = new ReadOnlySequence<byte>("payload"u8.ToArray()),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.AtMostOnce
                },
                cancellationToken).AsTask());
    }

    [Fact(Timeout = 5_000)]
    public async Task ConnectTimeoutCoversTheTransportConnectPhase()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        NeverCompletingTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport,
            configureOptions: options =>
                options.ConnectTimeout = TimeSpan.FromMilliseconds(50));
        await using IMqttZeroClient client = provider.CreateClient("edge");

        MqttZeroClientConnectException exception =
            await Assert.ThrowsAsync<MqttZeroClientConnectException>(
            () => client.ConnectAsync(cancellationToken).AsTask()
                .WaitAsync(TimeSpan.FromSeconds(2), cancellationToken));
        Assert.IsAssignableFrom<OperationCanceledException>(exception.InnerException);
        Assert.Equal(MqttZeroClientState.Disconnected, client.State);
    }

    [Fact(Timeout = 5_000)]
    public async Task ClosesConnectionFromIncompletePacketDeclaredLength()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport,
            configureOptions: options => options.MaximumPacketSize = 128);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            cancellationToken: cancellationToken);

        await transport.SendRawAsync(
            new byte[] { 0x30, 0x81, 0x01 },
            cancellationToken);

        await WaitForStateAsync(
            client,
            MqttZeroClientState.Disconnected,
            cancellationToken).WaitAsync(
                TimeSpan.FromSeconds(1),
                cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task RejectsUnsupportedPublishAndSubscriptionFeatures()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket
            {
                ReasonCode = MqttReasonCode.Success,
                MaximumQoS = MqttQualityOfServiceLevel.AtLeastOnce,
                RetainAvailable = false,
                WildcardSubscriptionAvailable = false,
                SubscriptionIdentifierAvailable = false,
                SharedSubscriptionAvailable = false
            },
            cancellationToken: cancellationToken);

        await Assert.ThrowsAsync<MqttZeroClientException>(() =>
            client.PublishAsync(
                CreatePublish(
                    "qos2",
                    MqttQualityOfServiceLevel.ExactlyOnce,
                    retain: false),
                cancellationToken).AsTask());
        await Assert.ThrowsAsync<MqttZeroClientException>(() =>
            client.PublishAsync(
                CreatePublish(
                    "retain",
                    MqttQualityOfServiceLevel.AtMostOnce,
                    retain: true),
                cancellationToken).AsTask());
        await Assert.ThrowsAsync<MqttZeroClientException>(() =>
            client.SubscribeAsync(
                [
                    new MqttZeroClientSubscriptionOptions
                    {
                        TopicFilter = "wild/#"
                    }
                ],
                cancellationToken).AsTask());
        await Assert.ThrowsAsync<MqttZeroClientException>(() =>
            client.SubscribeAsync(
                [
                    new MqttZeroClientSubscriptionOptions
                    {
                        TopicFilter = "$share/group/plain"
                    }
                ],
                cancellationToken).AsTask());
        await Assert.ThrowsAsync<MqttZeroClientException>(() =>
            client.SubscribeAsync(
                [
                    new MqttZeroClientSubscriptionOptions
                    {
                        TopicFilter = "plain",
                        SubscriptionIdentifier = 7
                    }
                ],
                cancellationToken).AsTask());
    }

    [Fact(Timeout = 30_000)]
    public async Task EnforcesBrokerOutboundPacketSize()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket
            {
                ReasonCode = MqttReasonCode.Success,
                MaximumPacketSize = 64
            },
            cancellationToken: cancellationToken);

        await Assert.ThrowsAsync<MqttZeroClientException>(() =>
            client.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = "large",
                    Payload = new ReadOnlySequence<byte>(new byte[128]),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.AtMostOnce
                },
                cancellationToken).AsTask());
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishRejectsInvalidTopic()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            cancellationToken: cancellationToken);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = "invalid/+",
                    Payload = new ReadOnlySequence<byte>("value"u8.ToArray())
                },
                cancellationToken).AsTask());
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task AcceptsPacketExactlyAtBrokerLimit()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket
            {
                ReasonCode = MqttReasonCode.Success,
                MaximumPacketSize = 7
            },
            cancellationToken: cancellationToken);

        await client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "a",
                Payload = new ReadOnlySequence<byte>("b"u8.ToArray())
            },
            cancellationToken);

        MqttPublishPacket packet = Assert.IsType<MqttPublishPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        Assert.Equal(
            MqttQualityOfServiceLevel.AtMostOnce,
            packet.QualityOfServiceLevel);
    }

    [Fact(Timeout = 30_000)]
    public async Task RejectsInvalidUserPropertyBeforeWriting()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            cancellationToken: cancellationToken);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            client.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = "valid/topic",
                    Payload = new ReadOnlySequence<byte>("value"u8.ToArray()),
                    Properties = new MqttPublishProperties
                    {
                        UserProperties =
                        [
                            new MqttUserProperty(
                                "name",
                                new string(['b', '\uD800']))
                        ]
                    }
                },
                cancellationToken).AsTask());
        Assert.Equal(MqttZeroClientState.Connected, client.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task ClosesConnectionWhenInboundPacketExceedsClientLimit()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport,
            configureOptions: options => options.MaximumPacketSize = 128);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            cancellationToken: cancellationToken);

        await transport.SendAsync(
            new MqttPublishPacket
            {
                TopicName = new ReadOnlySequence<byte>("large"u8.ToArray()),
                Payload = new ReadOnlySequence<byte>(new byte[256]),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtMostOnce
            },
            MqttProtocolVersion.V500,
            cancellationToken);

        await WaitForStateAsync(client, MqttZeroClientState.Disconnected, cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task ResolvesInboundTopicAliases()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: "alias/#",
            transport: transport,
            configureOptions: options => options.TopicAliasMaximum = 2);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            expectedFilter: "alias/#",
            cancellationToken: cancellationToken);

        await SendInboundAsync("alias/topic", "first");
        await SendInboundAsync(string.Empty, "second");

        MqttZeroClientMessageContext first = await sink.ReadAsync(cancellationToken);
        MqttZeroClientMessageContext second = await sink.ReadAsync(cancellationToken);
        Assert.Equal("alias/topic", first.Topic);
        Assert.Equal("alias/topic", second.Topic);
        Assert.Equal("first", Encoding.UTF8.GetString(first.Payload.ToArray()));
        Assert.Equal("second", Encoding.UTF8.GetString(second.Payload.ToArray()));

        async Task SendInboundAsync(string topic, string payload)
        {
            await transport.SendAsync(
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>(
                        Encoding.UTF8.GetBytes(topic)),
                    Payload = new ReadOnlySequence<byte>(
                        Encoding.UTF8.GetBytes(payload)),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.AtMostOnce,
                    TopicAlias = 1
                },
                MqttProtocolVersion.V500,
                cancellationToken: cancellationToken);
        }
    }

    [Fact(Timeout = 30_000)]
    public async Task UsesServerKeepAliveOverride()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport,
            configureOptions: options => options.KeepAlive = TimeSpan.FromSeconds(30));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(
            transport,
            client,
            new MqttConnAckPacket
            {
                ReasonCode = MqttReasonCode.Success,
                ServerKeepAlive = 1
            },
            cancellationToken: cancellationToken);

        _ = Assert.IsType<MqttPingReqPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(3),
                cancellationToken));
    }

    private static async Task ConnectAsync(
        ScriptedClientTransport transport,
        IMqttZeroClient client,
        MqttConnAckPacket connAck,
        string? expectedFilter = null,
        CancellationToken cancellationToken = default)
    {
        Task connecting = client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            connAck,
            MqttProtocolVersion.V500,
            cancellationToken);
        if (expectedFilter != null)
        {
            MqttSubscribePacket subscribe = Assert.IsType<MqttSubscribePacket>(
                await transport.ReadAsync(
                    MqttProtocolVersion.V500,
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
            Assert.Single(subscribe.Subscriptions);
            await transport.SendAsync(
                new MqttSubAckPacket
                {
                    PacketIdentifier = subscribe.PacketIdentifier,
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

    private static MqttZeroPublishMessage CreatePublish(
        string topic,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        bool retain)
    {
        return new MqttZeroPublishMessage
        {
            Topic = topic,
            Payload = new ReadOnlySequence<byte>("payload"u8.ToArray()),
            QualityOfServiceLevel = qualityOfServiceLevel,
            Retain = retain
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

    private sealed class NeverCompletingTransport : IMqttZeroClientTransport
    {
        public async ValueTask<IDuplexPipe> ConnectAsync(
            MqttZeroClientTransportContext context,
            CancellationToken cancellationToken)
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken)
                .ConfigureAwait(false);
            throw new InvalidOperationException("Unreachable.");
        }
    }
}
