using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;
using System.Collections.Concurrent;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientLifecycleConcurrencyTests
{
    [Fact(Timeout = 10_000)]
    public async Task DisposeFailsInflightPublishBeforeCompleting()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);
        Task<MqttZeroClientPublishResult> publishing = client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "inflight",
                Payload = new ReadOnlySequence<byte>("payload"u8.ToArray()),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
            },
            cancellationToken).AsTask();
        _ = await transport.ReadAsync(
            MqttProtocolVersion.V500,
            TimeSpan.FromSeconds(5),
            cancellationToken);

        await client.DisposeAsync();

        await Assert.ThrowsAsync<MqttZeroClientException>(
            () => publishing.WaitAsync(
                TimeSpan.FromSeconds(2),
                cancellationToken));
        Assert.Equal(MqttZeroClientState.Disconnected, client.State);
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentDisposeCallsWaitForTheSameCompletion()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ControlledClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);
        transport.BlockWrites = true;

        Task firstDispose = client.DisposeAsync().AsTask();
        await transport.WaitForBlockedWriteAsync(cancellationToken);
        Task secondDispose = client.DisposeAsync().AsTask();
        await Task.Delay(50, cancellationToken);
        Assert.False(secondDispose.IsCompleted);

        transport.ReleaseBlockedWrite();
        await Task.WhenAll(firstDispose, secondDispose);
    }

    [Fact(Timeout = 10_000)]
    public async Task DisconnectPropagatesCancellationAfterCleanup()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ControlledClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await ConnectAsync(transport, client, cancellationToken);
        transport.BlockWrites = true;
        using CancellationTokenSource operationCancellation =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        Task disconnecting = client.DisconnectAsync(
            cancellationToken: operationCancellation.Token).AsTask();
        await transport.WaitForBlockedWriteAsync(cancellationToken);
        operationCancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => disconnecting);
        Assert.Equal(MqttZeroClientState.Disconnected, client.State);
    }

    [Fact(Timeout = 10_000)]
    public async Task ConnectionMonitorStartsBeforeConnectedObserversComplete()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ControlledClientTransport transport = new();
        BlockingConnectedObserver observer = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport,
            configure: builder => builder.AddConnectionObserver(observer));
        await using IMqttZeroClient client = provider.CreateClient("edge");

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
        await observer.ConnectedStarted.Task.WaitAsync(cancellationToken);

        transport.AbortInput();
        await WaitForStateAsync(
            client,
            MqttZeroClientState.Disconnected,
            cancellationToken).WaitAsync(
                TimeSpan.FromSeconds(1),
                cancellationToken);

        observer.ReleaseConnected();
        await connecting;
        await observer.Disconnected.Task.WaitAsync(cancellationToken);
        Assert.Equal(["connected", "disconnected"], observer.Events);
    }

    [Fact(Timeout = 30_000)]
    public async Task ConcurrentConnectCallsCreateOneConnection()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: null,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");

        Task[] connecting =
        [
            client.ConnectAsync(cancellationToken).AsTask(),
            client.ConnectAsync(cancellationToken).AsTask(),
            client.ConnectAsync(cancellationToken).AsTask()
        ];
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            MqttProtocolVersion.V500,
            cancellationToken);

        await Task.WhenAll(connecting);
        Assert.Equal(1, transport.ConnectionCount);
        Assert.Equal(MqttZeroClientState.Connected, client.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task InitialSubscriptionFailureCleansConnectionAndAllowsRetry()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        ScriptedClientTransport transport = new();
        ConcurrentQueue<MqttZeroClientConnectedContext> connectedEvents = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500,
            topicFilter: "test/#",
            transport: transport,
            configure: builder => builder.AddConnectionObserver(
                new RecordingObserver(connectedEvents)));
        await using IMqttZeroClient client = provider.CreateClient("edge");

        await Assert.ThrowsAsync<MqttZeroClientException>(async () =>
        {
            Task connecting = client.ConnectAsync(cancellationToken).AsTask();
            MqttSubscribePacket subscribe = await AcceptConnectAndReadSubscribeAsync(
                transport,
                cancellationToken);
            await transport.SendAsync(
                new MqttSubAckPacket
                {
                    PacketIdentifier = subscribe.PacketIdentifier,
                    ReasonCodes = new byte[] { (byte)MqttReasonCode.NotAuthorized }
                },
                MqttProtocolVersion.V500,
                cancellationToken);
            await connecting;
        });

        Assert.Equal(MqttZeroClientState.Disconnected, client.State);
        Assert.Empty(connectedEvents);

        Task retrying = client.ConnectAsync(cancellationToken).AsTask();
        MqttSubscribePacket retrySubscribe = await AcceptConnectAndReadSubscribeAsync(
            transport,
            cancellationToken);
        await transport.SendAsync(
            new MqttSubAckPacket
            {
                PacketIdentifier = retrySubscribe.PacketIdentifier,
                ReasonCodes = new byte[] { (byte)MqttQualityOfServiceLevel.AtLeastOnce }
            },
            MqttProtocolVersion.V500,
            cancellationToken);
        await retrying;

        Assert.Equal(MqttZeroClientState.Connected, client.State);
        Assert.Single(connectedEvents);
        Assert.Equal(2, transport.ConnectionCount);
    }

    private static async Task<MqttSubscribePacket> AcceptConnectAndReadSubscribeAsync(
        ScriptedClientTransport transport,
        CancellationToken cancellationToken)
    {
        _ = Assert.IsType<MqttConnectPacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
        await transport.SendAsync(
            new MqttConnAckPacket { ReasonCode = MqttReasonCode.Success },
            MqttProtocolVersion.V500,
            cancellationToken);
        return Assert.IsType<MqttSubscribePacket>(
            await transport.ReadAsync(
                MqttProtocolVersion.V500,
                TimeSpan.FromSeconds(5),
                cancellationToken));
    }

    private static async Task ConnectAsync(
        ControlledClientTransport transport,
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

    private sealed class RecordingObserver(
        ConcurrentQueue<MqttZeroClientConnectedContext> connected)
        : IMqttZeroClientConnectionObserver
    {
        public ValueTask OnConnectedAsync(
            MqttZeroClientConnectedContext context,
            CancellationToken cancellationToken)
        {
            connected.Enqueue(context);
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(
            MqttZeroClientDisconnectedContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }

    private sealed class BlockingConnectedObserver
        : IMqttZeroClientConnectionObserver
    {
        private readonly TaskCompletionSource _release =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ConnectedStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Disconnected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<string> Events { get; } = [];

        public async ValueTask OnConnectedAsync(
            MqttZeroClientConnectedContext context,
            CancellationToken cancellationToken)
        {
            Events.Add("connected");
            ConnectedStarted.TrySetResult();
            await _release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        public ValueTask OnDisconnectedAsync(
            MqttZeroClientDisconnectedContext context,
            CancellationToken cancellationToken)
        {
            Events.Add("disconnected");
            Disconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public void ReleaseConnected()
        {
            _release.TrySetResult();
        }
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
