using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientPingTests
{
    [Fact(Timeout = 10_000)]
    public async Task PingWaitsForPingResponse()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);

        Task pinging = client.PingAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttPingReqPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        Assert.False(pinging.IsCompleted);

        await transport.SendAsync(
            new MqttPingRespPacket(),
            MqttProtocolVersion.V500,
            cancellationToken);
        await pinging;
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 10_000)]
    public async Task PingTimeoutClosesTheConnection()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport,
            configureOptions: options =>
                options.ResponseTimeout = TimeSpan.FromMilliseconds(50));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);

        Task pinging = client.PingAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttPingReqPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));

        await Assert.ThrowsAsync<TimeoutException>(() => pinging);
        while (client.State != MqttZeroClientState.Disconnected)
        {
            await Task.Delay(10, cancellationToken);
        }
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentPingsAreSerialized()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);

        Task first = client.PingAsync(cancellationToken).AsTask();
        Task second = client.PingAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttPingReqPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttPingRespPacket(),
            MqttProtocolVersion.V500,
            cancellationToken);
        await first;

        _ = Assert.IsType<MqttPingReqPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttPingRespPacket(),
            MqttProtocolVersion.V500,
            cancellationToken);
        await second;
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private static async Task ConnectAsync(
        ScriptedClientTransport transport,
        IMqttZeroClient client,
        CancellationToken cancellationToken)
    {
        Task connecting = client.ConnectAsync(cancellationToken).AsTask();
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            MqttProtocolVersion.V500,
            cancellationToken);
        await connecting;
    }
}
