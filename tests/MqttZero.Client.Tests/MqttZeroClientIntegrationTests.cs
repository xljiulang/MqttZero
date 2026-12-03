using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.DependencyInjection;
using MqttZero.Client.Diagnostics;
using MqttZero.Client.Handlers;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;
using System.Buffers;
using System.Globalization;
using System.Text;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientIntegrationTests
{
    [Theory(Timeout = 30_000)]
    [InlineData(MqttProtocolVersion.V500)]
    [InlineData(MqttProtocolVersion.V311)]
    public async Task PublishesAndReceivesAllQosLevels(MqttProtocolVersion version)
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        using ServiceProvider provider = ClientTestHost.Build(broker.Port, version);
        IMqttZeroClient client = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);
        Assert.Equal(MqttZeroClientState.Connected, client.State);

        MqttQualityOfServiceLevel[] levels =
        [
            MqttQualityOfServiceLevel.AtMostOnce,
            MqttQualityOfServiceLevel.AtLeastOnce,
            MqttQualityOfServiceLevel.ExactlyOnce
        ];
        foreach (MqttQualityOfServiceLevel level in levels)
        {
            byte[] payload = Encoding.UTF8.GetBytes($"payload-{(byte)level}");
            MqttZeroClientPublishResult result = await client.PublishAsync(
                new MqttZeroClientPublishMessage
                {
                    Topic = "test/topic",
                    Payload = new ReadOnlySequence<byte>(payload),
                    QualityOfService = level
                },
                cancellationToken);
            if (level != MqttQualityOfServiceLevel.AtMostOnce)
            {
                Assert.Equal(MqttReasonCode.Success, result.ReasonCode);
            }

            MqttZeroClientMessageContext received = await sink
                .ReadAsync(cancellationToken)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
            Assert.Equal("test/topic", received.Topic);
            Assert.Equal(payload, received.Payload.ToArray());
            Assert.Equal(
                Math.Min((byte)level, (byte)MqttQualityOfServiceLevel.AtLeastOnce),
                (byte)received.QualityOfService);
        }

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task DeliversRetainedMessagesToLateSubscribers()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null);
        IMqttZeroClient publisher = publisherProvider
            .GetRequiredKeyedService<IMqttZeroClient>("publisher");
        await publisher.ConnectAsync(cancellationToken);
        await publisher.PublishAsync(
            new MqttZeroClientPublishMessage
            {
                Topic = "test/retained",
                Payload = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("retained-value")),
                QualityOfService = MqttQualityOfServiceLevel.AtLeastOnce,
                Retain = true
            },
            cancellationToken);

        using ServiceProvider subscriberProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "subscriber",
            topicFilter: "test/retained");
        IMqttZeroClient subscriber = subscriberProvider
            .GetRequiredKeyedService<IMqttZeroClient>("subscriber");
        MessageSink sink = subscriberProvider.GetRequiredService<MessageSink>();
        await subscriber.ConnectAsync(cancellationToken);

        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.True(received.Retain);
        Assert.Equal("retained-value", Encoding.UTF8.GetString(received.Payload.ToArray()));

        await subscriber.DisconnectAsync(cancellationToken: cancellationToken);
        await publisher.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task DistributesSharedSubscriptionMessages()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        const int messageCount = 20;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null);
        using ServiceProvider firstProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "first",
            topicFilter: "$share/group/test/shared");
        using ServiceProvider secondProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "second",
            topicFilter: "$share/group/test/shared");
        IMqttZeroClient publisher = publisherProvider
            .GetRequiredKeyedService<IMqttZeroClient>("publisher");
        IMqttZeroClient first = firstProvider.GetRequiredKeyedService<IMqttZeroClient>("first");
        IMqttZeroClient second = secondProvider.GetRequiredKeyedService<IMqttZeroClient>("second");
        MessageSink firstSink = firstProvider.GetRequiredService<MessageSink>();
        MessageSink secondSink = secondProvider.GetRequiredService<MessageSink>();
        await publisher.ConnectAsync(cancellationToken);
        await first.ConnectAsync(cancellationToken);
        await second.ConnectAsync(cancellationToken);

        TaskCompletionSource completed =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        int received = 0;
        int firstCount = 0;
        int secondCount = 0;

        _ = ReadSharedAsync(firstSink, isFirst: true);
        _ = ReadSharedAsync(secondSink, isFirst: false);
        for (int index = 0; index < messageCount; index++)
        {
            await publisher.PublishAsync(
                new MqttZeroClientPublishMessage
                {
                    Topic = "test/shared",
                    Payload = new ReadOnlySequence<byte>(
                        Encoding.UTF8.GetBytes(
                            index.ToString(CultureInfo.InvariantCulture))),
                    QualityOfService = MqttQualityOfServiceLevel.AtLeastOnce
                },
                cancellationToken);
        }

        await completed.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);
        Assert.Equal(messageCount, received);
        Assert.True(firstCount > 0);
        Assert.True(secondCount > 0);

        await second.DisconnectAsync(cancellationToken: cancellationToken);
        await first.DisconnectAsync(cancellationToken: cancellationToken);
        await publisher.DisconnectAsync(cancellationToken: cancellationToken);

        async Task ReadSharedAsync(MessageSink sink, bool isFirst)
        {
            while (true)
            {
                _ = await sink.ReadAsync(cancellationToken).ConfigureAwait(false);
                if (isFirst)
                {
                    Interlocked.Increment(ref firstCount);
                }
                else
                {
                    Interlocked.Increment(ref secondCount);
                }

                if (Interlocked.Increment(ref received) == messageCount)
                {
                    completed.TrySetResult();
                }
            }
        }
    }

    [Fact(Timeout = 30_000)]
    public async Task PublishesTheWillWhenTheTransportDrops()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        using ServiceProvider subscriberProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "subscriber",
            topicFilter: "test/will");
        IMqttZeroClient subscriber = subscriberProvider
            .GetRequiredKeyedService<IMqttZeroClient>("subscriber");
        MessageSink sink = subscriberProvider.GetRequiredService<MessageSink>();
        await subscriber.ConnectAsync(cancellationToken);

        using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null,
            configure: builder => builder.UseTransport<AbortableTransport>(),
            configureOptions: options => options.Will = new MqttZeroClientWillOptions
            {
                Topic = "test/will",
                Payload = Encoding.UTF8.GetBytes("gone"),
                QualityOfService = MqttQualityOfServiceLevel.AtLeastOnce
            });
        IMqttZeroClient publisher = publisherProvider
            .GetRequiredKeyedService<IMqttZeroClient>("publisher");
        AbortableTransport transport = publisherProvider
            .GetRequiredKeyedService<AbortableTransport>("publisher");
        await publisher.ConnectAsync(cancellationToken);
        await transport.AbortAsync();

        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal("test/will", received.Topic);
        Assert.Equal("gone", Encoding.UTF8.GetString(received.Payload.ToArray()));

        await subscriber.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task ReportsHealthFromTheConnectionState()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        using ServiceProvider provider = ClientTestHost.Build(broker.Port, MqttProtocolVersion.V500);
        IMqttZeroClient client = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        Assert.Equal(MqttZeroClientState.Stopped, client.State);

        await client.ConnectAsync(cancellationToken);
        MqttZeroClientDiagnosticsSnapshot snapshot = client.GetDiagnostics();
        Assert.Equal(MqttZeroClientState.Connected, snapshot.State);

        await client.DisconnectAsync(cancellationToken: cancellationToken);
        Assert.Equal(MqttZeroClientState.Stopped, client.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task ReconnectsAndResubscribesAfterTheTransportDrops()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            configure: builder => builder.UseTransport<AbortableTransport>(),
            configureOptions: options =>
            {
                options.Reconnect.Enabled = true;
                options.Reconnect.InitialDelay = TimeSpan.FromMilliseconds(100);
                options.Reconnect.MaxDelay = TimeSpan.FromMilliseconds(200);
            });
        IMqttZeroClient client = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);
        AbortableTransport transport = provider
            .GetRequiredKeyedService<AbortableTransport>("edge");
        Assert.True(transport.HasPipe);

        await transport.AbortAsync();
        await WaitForReconnectAsync(client, cancellationToken);

        byte[] payload = Encoding.UTF8.GetBytes("reconnected");
        await client.PublishAsync(
            new MqttZeroClientPublishMessage
            {
                Topic = "test/reconnect",
                Payload = new ReadOnlySequence<byte>(payload),
                QualityOfService = MqttQualityOfServiceLevel.AtLeastOnce
            },
            cancellationToken);
        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal(payload, received.Payload.ToArray());
        Assert.True(client.GetDiagnostics().Reconnects >= 1);

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private static async Task WaitForReconnectAsync(
        IMqttZeroClient client,
        CancellationToken cancellationToken)
    {
        TimeSpan timeout = TimeSpan.FromSeconds(10);
        long start = Environment.TickCount64;
        while (client.State != MqttZeroClientState.Connected ||
            client.GetDiagnostics().Reconnects < 1)
        {
            if (Environment.TickCount64 - start > timeout.TotalMilliseconds)
            {
                MqttZeroClientDiagnosticsSnapshot snapshot = client.GetDiagnostics();
                throw new TimeoutException(
                    $"The client did not reconnect within {timeout}: " +
                    $"state={snapshot.State}, reconnects={snapshot.Reconnects}, " +
                    $"error={snapshot.LastError ?? "<none>"}.");
            }

            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
        }
    }
}
