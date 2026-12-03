using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Collections.Concurrent;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientConnectionObserverTests
{
    [Fact(Timeout = 30_000)]
    public async Task ReportsConnectedAndGracefulDisconnectWithClientInstance()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        RecordingObserver observer = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            configure: builder => builder.AddConnectionObserver(observer));
        await using IMqttZeroClient client = provider.CreateClient("edge");

        await client.ConnectAsync(cancellationToken);
        await client.DisconnectAsync(cancellationToken: cancellationToken);

        MqttZeroClientConnectedContext connected =
            Assert.Single(observer.Connected);
        MqttZeroClientDisconnectedContext disconnected =
            Assert.Single(observer.Disconnected);
        Assert.Same(client, connected.Client);
        Assert.Same(client, disconnected.Client);
        Assert.True(disconnected.WasGraceful);
        Assert.Null(disconnected.Exception);
        Assert.Equal(MqttZeroClientState.Stopped, disconnected.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task ObserverFailureDoesNotBlockFollowingObservers()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        RecordingObserver observer = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            configure: builder => builder
                .AddConnectionObserver(new ThrowingObserver())
                .AddConnectionObserver(observer));
        await using IMqttZeroClient client = provider.CreateClient("edge");

        await client.ConnectAsync(cancellationToken);
        await client.DisconnectAsync(cancellationToken: cancellationToken);

        Assert.Single(observer.Connected);
        Assert.Single(observer.Disconnected);
    }

    [Fact(Timeout = 30_000)]
    public async Task NetworkDropReportsOneDisconnectedEventWithoutReconnect()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        AbortableTransport transport = new();
        RecordingObserver observer = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            transport: transport,
            configure: builder => builder.AddConnectionObserver(observer));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        await transport.AbortAsync();
        while (observer.Disconnected.IsEmpty)
        {
            await Task.Delay(10, cancellationToken);
        }

        Assert.Equal(MqttZeroClientState.Stopped, client.State);
        Assert.Single(observer.Disconnected);
        MqttZeroClientDisconnectedContext disconnected =
            Assert.Single(observer.Disconnected);
        Assert.False(disconnected.WasGraceful);
        Assert.Same(client, disconnected.Client);
        await Task.Delay(100, cancellationToken);
        Assert.Single(observer.Disconnected);
    }

    [Fact(Timeout = 30_000)]
    public async Task DisconnectedObserverCanReconnectTheSameClient()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        AbortableTransport transport = new();
        ReconnectingObserver observer = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            transport: transport,
            configure: builder => builder.AddConnectionObserver(observer));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        await transport.AbortAsync();
        await observer.Reconnected.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);

        Assert.Equal(MqttZeroClientState.Connected, client.State);
        Assert.Equal(2, observer.ConnectedCount);
        Assert.Equal(1, observer.DisconnectedCount);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private sealed class RecordingObserver : IMqttZeroClientConnectionObserver
    {
        public ConcurrentQueue<MqttZeroClientConnectedContext> Connected { get; } = [];

        public ConcurrentQueue<MqttZeroClientDisconnectedContext> Disconnected { get; } = [];

        public ValueTask OnConnectedAsync(
            MqttZeroClientConnectedContext context,
            CancellationToken cancellationToken)
        {
            Connected.Enqueue(context);

            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(
            MqttZeroClientDisconnectedContext context,
            CancellationToken cancellationToken)
        {
            Disconnected.Enqueue(context);

            return ValueTask.CompletedTask;
        }
    }

    private sealed class ThrowingObserver : IMqttZeroClientConnectionObserver
    {
        public ValueTask OnConnectedAsync(
            MqttZeroClientConnectedContext context,
            CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("connected failure");
        }

        public ValueTask OnDisconnectedAsync(
            MqttZeroClientDisconnectedContext context,
            CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("disconnected failure");
        }
    }

    private sealed class ReconnectingObserver : IMqttZeroClientConnectionObserver
    {
        public TaskCompletionSource Reconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int ConnectedCount { get; private set; }

        public int DisconnectedCount { get; private set; }

        public ValueTask OnConnectedAsync(
            MqttZeroClientConnectedContext context,
            CancellationToken cancellationToken)
        {
            ConnectedCount++;
            if (ConnectedCount == 2)
            {
                Reconnected.TrySetResult();
            }

            return ValueTask.CompletedTask;
        }

        public async ValueTask OnDisconnectedAsync(
            MqttZeroClientDisconnectedContext context,
            CancellationToken cancellationToken)
        {
            DisconnectedCount++;
            await context.Client.ConnectAsync(cancellationToken);
        }
    }
}
