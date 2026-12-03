using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;
using System.Text;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientPublishExtensionTests
{
    [Fact(Timeout = 30_000)]
    public async Task PublishesWithASequencePayload()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);

        await client.PublishAsync(
            "test/sequence",
            new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("sequence")),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink.ReadAsync(cancellationToken);
        Assert.Equal("sequence", Encoding.UTF8.GetString(received.Payload.ToArray()));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesWithAMemoryPayload()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);

        await client.PublishAsync(
            "test/memory",
            Encoding.UTF8.GetBytes("memory"),
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink.ReadAsync(cancellationToken);
        Assert.Equal("memory", Encoding.UTF8.GetString(received.Payload.ToArray()));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesWithAPipeFactory()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);

        await client.PublishAsync(
            "test/pipe",
            async writer =>
            {
                await writer.WriteAsync(
                    Encoding.UTF8.GetBytes("pipe-"),
                    cancellationToken).ConfigureAwait(false);
                await writer.WriteAsync(
                    Encoding.UTF8.GetBytes("factory"),
                    cancellationToken).ConfigureAwait(false);
            },
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink.ReadAsync(cancellationToken);
        Assert.Equal("pipe-factory", Encoding.UTF8.GetString(received.Payload.ToArray()));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesWithAStreamPayload()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);

        using MemoryStream stream = new(Encoding.UTF8.GetBytes("stream"));
        await client.PublishAsync(
            "test/stream",
            stream,
            MqttQualityOfServiceLevel.AtLeastOnce,
            cancellationToken: cancellationToken);

        MqttZeroClientMessageContext received = await sink.ReadAsync(cancellationToken);
        Assert.Equal("stream", Encoding.UTF8.GetString(received.Payload.ToArray()));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task EnforcesTheMaximumPacketSizeForPipeFactoryPayloads()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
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
                MaximumPacketSize = 128
            },
            MqttProtocolVersion.V500,
            cancellationToken);
        await connecting;

        await Assert.ThrowsAsync<InvalidOperationException>(
            async () => await client.PublishAsync(
                "test/limit",
                async writer => await writer.WriteAsync(
                    new byte[256],
                    cancellationToken).ConfigureAwait(false),
                MqttQualityOfServiceLevel.AtMostOnce,
                cancellationToken: cancellationToken));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }
}
