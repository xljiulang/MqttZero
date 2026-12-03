using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Handlers;
using MqttZero.Client.Tests.Support;
using MqttZero.Client.Transport;
using MqttZero.Protocol;
using System.Buffers;
using System.Text;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientWebSocketTests
{
    [Theory(Timeout = 30_000)]
    [InlineData(MqttProtocolVersion.V500)]
    [InlineData(MqttProtocolVersion.V311)]
    public async Task PublishesAndReceivesOverWebSocket(MqttProtocolVersion version)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartWebSocketAsync();
        using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            version,
            webSocket: true);
        IMqttZeroClient client = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);
        Assert.Equal(MqttZeroClientState.Connected, client.State);
        Assert.Equal(MqttZeroClientTransportKind.WebSocket, client.TransportKind);

        byte[] payload = Encoding.UTF8.GetBytes("web-socket");
        await client.PublishAsync(
            new MqttZeroClientPublishMessage
            {
                Topic = "test/ws",
                Payload = new ReadOnlySequence<byte>(payload),
                QualityOfService = MqttQualityOfServiceLevel.AtLeastOnce
            },
            cancellationToken);
        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal(payload, received.Payload.ToArray());

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Theory(Timeout = 30_000)]
    [InlineData(MqttProtocolVersion.V500)]
    [InlineData(MqttProtocolVersion.V311)]
    public async Task PublishesAndReceivesOverSecureWebSocket(MqttProtocolVersion version)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartSecureWebSocketAsync();
        using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            version,
            webSocket: true,
            secureWebSocket: true,
            expectedServerThumbprint: broker.CertificateThumbprint);
        IMqttZeroClient client = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);
        Assert.Equal(MqttZeroClientState.Connected, client.State);
        Assert.Equal(MqttZeroClientTransportKind.WebSocketTls, client.TransportKind);

        byte[] payload = Encoding.UTF8.GetBytes("secure-web-socket");
        await client.PublishAsync(
            new MqttZeroClientPublishMessage
            {
                Topic = "test/wss",
                Payload = new ReadOnlySequence<byte>(payload),
                QualityOfService = MqttQualityOfServiceLevel.AtLeastOnce
            },
            cancellationToken);
        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal(payload, received.Payload.ToArray());

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }
}
