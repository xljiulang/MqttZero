using MqttZero.BrokerBenchmarks;
using MqttZero.Protocol;
using System.Net;
using System.Net.Sockets;
using System.Reflection;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class RawMqttClientSocketTests
{
    [Fact(Timeout = 30_000)]
    public async Task ConnectedClientUsesNoDelayStreamSocket()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        await using RawMqttClient client =
            broker.CreateRawClient(MqttProtocolVersion.V500);

        await client.ConnectAsync(
            "raw-socket-options",
            TestContext.Current.CancellationToken);

        Socket socket = GetSocket(client);
        Assert.True(socket.Connected);
        Assert.True(socket.NoDelay);
        Assert.Equal(SocketType.Stream, socket.SocketType);
        Assert.Equal(ProtocolType.Tcp, socket.ProtocolType);
    }

    [Fact(Timeout = 30_000)]
    public async Task DisposeClosesAndReleasesSocket()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        RawMqttClient client =
            broker.CreateRawClient(MqttProtocolVersion.V500);
        await client.ConnectAsync(
            "raw-socket-dispose",
            TestContext.Current.CancellationToken);
        Socket socket = GetSocket(client);

        await client.DisposeAsync();

        Assert.Null(GetSocketField().GetValue(client));
        Assert.True(socket.SafeHandle.IsClosed);
    }

    [Fact(Timeout = 30_000)]
    public async Task FailedConnectReleasesSocket()
    {
        int port = GetUnusedPort();
        await using RawMqttClient client = new(
            new RawMqttClientOptions
            {
                Host = "127.0.0.1",
                Port = port,
                ProtocolVersion = MqttProtocolVersion.V500
            });

        await Assert.ThrowsAnyAsync<SocketException>(
            async () => await client.ConnectAsync(
                "raw-socket-failed-connect",
                TestContext.Current.CancellationToken));

        Assert.Null(GetSocketField().GetValue(client));
    }

    [Fact(Timeout = 30_000)]
    public async Task DisconnectAndDisposeAreIdempotent()
    {
        await using TestBrokerHost broker = await TestBrokerHost.StartAsync();
        RawMqttClient client =
            broker.CreateRawClient(MqttProtocolVersion.V500);
        await client.ConnectAsync(
            "raw-socket-idempotent",
            TestContext.Current.CancellationToken);

        await client.DisconnectAsync(
            TestContext.Current.CancellationToken);
        await client.DisconnectAsync(
            TestContext.Current.CancellationToken);
        await client.DisposeAsync();
        await client.DisposeAsync();

        Assert.False(client.IsConnected);
        Assert.Null(GetSocketField().GetValue(client));
    }

    private static Socket GetSocket(RawMqttClient client)
    {
        return Assert.IsType<Socket>(GetSocketField().GetValue(client));
    }

    private static FieldInfo GetSocketField()
    {
        return typeof(RawMqttClient).GetField(
            "_socket",
            BindingFlags.Instance | BindingFlags.NonPublic) ??
            throw new InvalidOperationException(
                "RawMqttClient does not own a Socket field.");
    }

    private static int GetUnusedPort()
    {
        using Socket socket = new(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);
        socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        return ((IPEndPoint)socket.LocalEndPoint!).Port;
    }
}
