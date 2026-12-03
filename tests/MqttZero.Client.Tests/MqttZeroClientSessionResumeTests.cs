using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientSessionResumeTests
{
    [Fact(Timeout = 30_000)]
    public async Task ReplaysQos1PublishAfterSessionResume()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = CreateScriptedProvider(transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");

        Task connect = client.ConnectAsync(cancellationToken).AsTask();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);
        await connect;

        Task<MqttZeroClientPublishResult> publish = client
            .PublishAsync(CreateMessage("test/qos1", MqttQualityOfServiceLevel.AtLeastOnce), cancellationToken)
            .AsTask();
        MqttPublishPacket first = Assert.IsType<MqttPublishPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        Assert.False(first.Duplicate);
        ushort packetIdentifier = first.PacketIdentifier;

        transport.Abort();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);

        MqttPublishPacket replay = Assert.IsType<MqttPublishPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        Assert.True(replay.Duplicate);
        Assert.Equal(packetIdentifier, replay.PacketIdentifier);

        await transport.SendAsync(
            new MqttPubAckPacket
            {
                PacketIdentifier = packetIdentifier,
                ReasonCode = MqttReasonCode.Success
            },
            MqttProtocolVersion.V500,
            cancellationToken);
        MqttZeroClientPublishResult result = await publish.WaitAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(packetIdentifier, result.PacketIdentifier);
        Assert.Equal(MqttReasonCode.Success, result.ReasonCode);

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task ReplaysQos2PubRelAfterSessionResume()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = CreateScriptedProvider(transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");

        Task connect = client.ConnectAsync(cancellationToken).AsTask();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);
        await connect;

        Task<MqttZeroClientPublishResult> publish = client
            .PublishAsync(CreateMessage("test/qos2", MqttQualityOfServiceLevel.ExactlyOnce), cancellationToken)
            .AsTask();
        MqttPublishPacket first = Assert.IsType<MqttPublishPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        ushort packetIdentifier = first.PacketIdentifier;
        await transport.SendAsync(
            new MqttPubRecPacket
            {
                PacketIdentifier = packetIdentifier,
                ReasonCode = MqttReasonCode.Success
            },
            MqttProtocolVersion.V500,
            cancellationToken);
        MqttPubRelPacket pubRel = Assert.IsType<MqttPubRelPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        Assert.Equal(packetIdentifier, pubRel.PacketIdentifier);

        transport.Abort();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);

        MqttPubRelPacket replay = Assert.IsType<MqttPubRelPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        Assert.Equal(packetIdentifier, replay.PacketIdentifier);

        await transport.SendAsync(
            new MqttPubCompPacket
            {
                PacketIdentifier = packetIdentifier,
                ReasonCode = MqttReasonCode.Success
            },
            MqttProtocolVersion.V500,
            cancellationToken);
        MqttZeroClientPublishResult result = await publish.WaitAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(MqttReasonCode.Success, result.ReasonCode);

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task DeduplicatesInboundQos2AcrossSessions()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = CreateScriptedProvider(
            transport,
            topicFilter: "test/#");
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();

        Task connect = client.ConnectAsync(cancellationToken).AsTask();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);
        await connect;

        await transport.SendAsync(
            CreateInboundPublish("test/dedupe", 7, duplicate: false),
            MqttProtocolVersion.V500,
            cancellationToken);
        Assert.IsType<MqttPubRecPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        _ = await sink.ReadAsync(cancellationToken);

        transport.Abort();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);

        await transport.SendAsync(
            CreateInboundPublish("test/dedupe", 7, duplicate: true),
            MqttProtocolVersion.V500,
            cancellationToken);
        Assert.IsType<MqttPubRecPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        await AssertNoMessageAsync(sink, cancellationToken);

        await transport.SendAsync(
            new MqttPubRelPacket
            {
                PacketIdentifier = 7,
                ReasonCode = MqttReasonCode.Success
            },
            MqttProtocolVersion.V500,
            cancellationToken);
        Assert.IsType<MqttPubCompPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task FailsInflightWhenSessionIsNotResumed()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = CreateScriptedProvider(transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");

        Task connect = client.ConnectAsync(cancellationToken).AsTask();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);
        await connect;

        Task<MqttZeroClientPublishResult> publish = client
            .PublishAsync(CreateMessage("test/qos1", MqttQualityOfServiceLevel.AtLeastOnce), cancellationToken)
            .AsTask();
        _ = await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken);

        transport.Abort();
        await AcceptConnectAsync(transport, sessionPresent: false, cancellationToken);

        await Assert.ThrowsAsync<MqttZeroClientSessionLostException>(
            () => publish.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task FailsInflightWhenReconnectIsDisabled()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            name: "edge",
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");

        Task connect = client.ConnectAsync(cancellationToken).AsTask();
        await AcceptConnectAsync(transport, sessionPresent: true, cancellationToken);
        await connect;

        Task<MqttZeroClientPublishResult> publish = client
            .PublishAsync(CreateMessage("test/qos1", MqttQualityOfServiceLevel.AtLeastOnce), cancellationToken)
            .AsTask();
        _ = await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken);

        transport.Abort();
        await Assert.ThrowsAsync<MqttZeroClientSessionLostException>(
            () => publish.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken));
    }

    [Fact(Timeout = 30_000)]
    public async Task ResumesSessionOnRealBroker()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        AbortableTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "subscriber",
            topicFilter: "test/resume",
            transport: transport,
            configureOptions: options =>
            {
                options.CleanStart = false;
                options.SessionExpiryInterval = TimeSpan.FromMinutes(1);
                options.Reconnect.Enabled = true;
                options.Reconnect.InitialDelay = TimeSpan.FromMilliseconds(50);
                options.Reconnect.MaxDelay = TimeSpan.FromMilliseconds(100);
            });
        await using IMqttZeroClient subscriber = provider.CreateClient("subscriber");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await subscriber.ConnectAsync(cancellationToken);

        await using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null);
        await using IMqttZeroClient publisher =
            publisherProvider.CreateClient("publisher");
        await publisher.ConnectAsync(cancellationToken);
        await publisher.PublishAsync(
            CreateMessage("test/resume", MqttQualityOfServiceLevel.AtLeastOnce),
            cancellationToken);
        _ = await sink.ReadAsync(cancellationToken);

        await transport.AbortAsync();
        await WaitForResumeAsync(subscriber, cancellationToken);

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

    private static ServiceProvider CreateScriptedProvider(
        ScriptedClientTransport transport,
        string? topicFilter = null)
    {
        return ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            name: "edge",
            topicFilter: topicFilter,
            transport: transport,
            configureOptions: options =>
            {
                options.CleanStart = false;
                options.SessionExpiryInterval = TimeSpan.FromMinutes(1);
                options.Reconnect.Enabled = true;
                options.Reconnect.InitialDelay = TimeSpan.FromMilliseconds(50);
                options.Reconnect.MaxDelay = TimeSpan.FromMilliseconds(100);
            });
    }

    private static async Task AcceptConnectAsync(
        ScriptedClientTransport transport,
        bool sessionPresent,
        CancellationToken cancellationToken)
    {
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(MqttProtocolVersion.V500, TimeSpan.FromSeconds(5), cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket
            {
                ReasonCode = MqttReasonCode.Success,
                SessionPresent = sessionPresent
            },
            MqttProtocolVersion.V500,
            cancellationToken);
    }

    private static MqttZeroPublishMessage CreateMessage(
        string topic,
        MqttQualityOfServiceLevel qualityOfServiceLevel)
    {
        return new MqttZeroPublishMessage
        {
            Topic = topic,
            Payload = new ReadOnlySequence<byte>(new byte[8]),
            QualityOfServiceLevel = qualityOfServiceLevel
        };
    }

    private static MqttPublishPacket CreateInboundPublish(
        string topic,
        ushort packetIdentifier,
        bool duplicate)
    {
        return new MqttPublishPacket
        {
            TopicName = new ReadOnlySequence<byte>(System.Text.Encoding.UTF8.GetBytes(topic)),
            Payload = new ReadOnlySequence<byte>(new byte[8]),
            QualityOfServiceLevel = MqttQualityOfServiceLevel.ExactlyOnce,
            PacketIdentifier = packetIdentifier,
            Duplicate = duplicate
        };
    }

    private static async Task AssertNoMessageAsync(
        MessageSink sink,
        CancellationToken cancellationToken)
    {
        await Assert.ThrowsAsync<TimeoutException>(
            async () => await sink
                .ReadAsync(cancellationToken)
                .AsTask()
                .WaitAsync(TimeSpan.FromMilliseconds(300), cancellationToken));
    }

    private static async Task WaitForResumeAsync(
        IMqttZeroClient client,
        CancellationToken cancellationToken)
    {
        long deadline = Environment.TickCount64 + 10_000;
        while (Environment.TickCount64 < deadline)
        {
            if (client.State == MqttZeroClientState.Connected &&
                client.SessionPresent)
            {
                return;
            }

            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
        }

        throw new TimeoutException(
            $"The client did not resume its session: state={client.State}, sessionPresent={client.SessionPresent}.");
    }
}
