using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Tests.Support;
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
        await using ServiceProvider provider = ClientTestHost.Build(broker.Port, version);
        await using IMqttZeroClient client = provider.CreateClient("edge");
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
                new MqttZeroPublishMessage
                {
                    Topic = "test/topic",
                    Payload = new ReadOnlySequence<byte>(payload),
                    QualityOfServiceLevel = level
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
                (byte)received.QualityOfServiceLevel);
        }

        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task CustomArrayPoolFactoryIsUsedByClient()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        TrackingArrayPool pool = new();
        await using TestBrokerHost broker =
            await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            arrayPoolFactory: new FixedArrayPoolFactory(pool));
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        await client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "factory/client",
                Payload = new ReadOnlySequence<byte>(new byte[128]),
                QualityOfServiceLevel =
                    MqttQualityOfServiceLevel.AtMostOnce
            },
            cancellationToken);

        Assert.True(pool.RentCount > 0);
        Assert.Equal(0, pool.OutstandingBytes);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private sealed class FixedArrayPoolFactory(
        ArrayPool<byte> pool) : IMqttZeroArrayPoolFactory
    {
        public ArrayPool<byte> Create()
        {
            return pool;
        }
    }

    [Fact(Timeout = 30_000)]
    public async Task DeliversRetainedMessagesToLateSubscribers()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null);
        await using IMqttZeroClient publisher =
            publisherProvider.CreateClient("publisher");
        await publisher.ConnectAsync(cancellationToken);
        await publisher.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "test/retained",
                Payload = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("retained-value")),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                Retain = true
            },
            cancellationToken);

        await using ServiceProvider subscriberProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "subscriber",
            topicFilter: "test/retained");
        await using IMqttZeroClient subscriber =
            subscriberProvider.CreateClient("subscriber");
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
        await using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null);
        await using ServiceProvider firstProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "first",
            topicFilter: "$share/group/test/shared");
        await using ServiceProvider secondProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "second",
            topicFilter: "$share/group/test/shared");
        await using IMqttZeroClient publisher =
            publisherProvider.CreateClient("publisher");
        await using IMqttZeroClient first = firstProvider.CreateClient("first");
        await using IMqttZeroClient second = secondProvider.CreateClient("second");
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
                new MqttZeroPublishMessage
                {
                    Topic = "test/shared",
                    Payload = new ReadOnlySequence<byte>(
                        Encoding.UTF8.GetBytes(
                            index.ToString(CultureInfo.InvariantCulture))),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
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
        await using ServiceProvider subscriberProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "subscriber",
            topicFilter: "test/will");
        await using IMqttZeroClient subscriber =
            subscriberProvider.CreateClient("subscriber");
        MessageSink sink = subscriberProvider.GetRequiredService<MessageSink>();
        await subscriber.ConnectAsync(cancellationToken);

        AbortableTransport transport = new();
        await using ServiceProvider publisherProvider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            name: "publisher",
            topicFilter: null,
            transport: transport,
            configureOptions: options => options.Will = new MqttZeroClientWillOptions
            {
                Topic = "test/will",
                Payload = Encoding.UTF8.GetBytes("gone"),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                PayloadFormatIndicator = MqttPayloadFormatIndicator.Utf8,
                MessageExpiryInterval = 15,
                ContentType = "text/plain"
            });
        await using IMqttZeroClient publisher =
            publisherProvider.CreateClient("publisher");
        await publisher.ConnectAsync(cancellationToken);
        await transport.AbortAsync();

        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal("test/will", received.Topic);
        Assert.Equal("gone", Encoding.UTF8.GetString(received.Payload.ToArray()));
        Assert.Equal(MqttPayloadFormatIndicator.Utf8, received.Properties.PayloadFormatIndicator);
        Assert.Equal(15u, received.Properties.MessageExpiryInterval);
        Assert.Equal("text/plain", received.Properties.ContentType);

        await subscriber.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task DeliversMqtt5PropertiesToHandlers()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(broker.Port, MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);

        byte[] correlationData = Encoding.UTF8.GetBytes("correlation");
        MqttZeroClientPublishResult result = await client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "test/properties",
                Payload = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("properties")),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                Properties = new MqttPublishProperties
                {
                    PayloadFormatIndicator = MqttPayloadFormatIndicator.Utf8,
                    MessageExpiryInterval = 30,
                    ContentType = "text/plain",
                    ResponseTopic = "test/reply",
                    CorrelationData = correlationData,
                    UserProperties =
                    [
                        new MqttUserProperty("trace", "first"),
                        new MqttUserProperty("trace", "second")
                    ]
                }
            },
            cancellationToken);
        Assert.Equal(MqttReasonCode.Success, result.ReasonCode);

        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal(MqttPayloadFormatIndicator.Utf8, received.Properties.PayloadFormatIndicator);
        Assert.Equal(30u, received.Properties.MessageExpiryInterval);
        Assert.Equal("text/plain", received.Properties.ContentType);
        Assert.Equal("test/reply", received.Properties.ResponseTopic);
        Assert.Equal(correlationData, received.Properties.CorrelationData?.ToArray());
        Assert.Equal(2, received.Properties.UserProperties.Count);
        Assert.Equal("trace", received.Properties.UserProperties[0].Name);
        Assert.Equal("first", received.Properties.UserProperties[0].Value);
        Assert.Equal("second", received.Properties.UserProperties[1].Value);
        Assert.Equal(MqttQualityOfServiceLevel.AtLeastOnce, received.QualityOfServiceLevel);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task StripsPublishPropertiesWhenUsingMqtt311()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(broker.Port, MqttProtocolVersion.V311);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);

        await client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "test/properties",
                Payload = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("v311")),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                Properties = new MqttPublishProperties
                {
                    PayloadFormatIndicator = MqttPayloadFormatIndicator.Utf8,
                    MessageExpiryInterval = 30,
                    ContentType = "text/plain",
                    ResponseTopic = "test/reply",
                    CorrelationData = Encoding.UTF8.GetBytes("correlation"),
                    UserProperties = [new MqttUserProperty("trace", "value")]
                }
            },
            cancellationToken);

        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Null(received.Properties.PayloadFormatIndicator);
        Assert.Null(received.Properties.MessageExpiryInterval);
        Assert.Null(received.Properties.ContentType);
        Assert.Null(received.Properties.ResponseTopic);
        Assert.Null(received.Properties.CorrelationData);
        Assert.Empty(received.Properties.UserProperties);
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task RejectsInvalidUtf8PayloadsWhenThePayloadFormatIndicatorIsUtf8()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(broker.Port, MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        await client.ConnectAsync(cancellationToken);

        await Assert.ThrowsAsync<ArgumentException>(
            async () => await client.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = "test/properties",
                    Payload = new ReadOnlySequence<byte>(new byte[] { 0xC3, 0x28 }),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                    Properties = new MqttPublishProperties
                    {
                        PayloadFormatIndicator = MqttPayloadFormatIndicator.Utf8
                    }
                },
                cancellationToken));
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    [Fact(Timeout = 30_000)]
    public async Task ReportsHealthFromTheConnectionState()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        await using ServiceProvider provider = ClientTestHost.Build(broker.Port, MqttProtocolVersion.V500);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        Assert.Equal(MqttZeroClientState.Disconnected, client.State);

        await client.ConnectAsync(cancellationToken);
        MqttZeroClientDiagnosticsSnapshot snapshot = client.GetDiagnostics();
        Assert.Equal(MqttZeroClientState.Connected, snapshot.State);

        await client.DisconnectAsync(cancellationToken: cancellationToken);
        Assert.Equal(MqttZeroClientState.Disconnected, client.State);
    }

    [Fact(Timeout = 30_000)]
    public async Task DoesNotReconnectAutomaticallyAndCanConnectAgain()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        await using TestBrokerHost broker = await TestBrokerHost.StartTcpAsync();
        AbortableTransport transport = new();
        await using ServiceProvider provider = ClientTestHost.Build(
            broker.Port,
            MqttProtocolVersion.V500,
            transport: transport);
        await using IMqttZeroClient client = provider.CreateClient("edge");
        MessageSink sink = provider.GetRequiredService<MessageSink>();
        await client.ConnectAsync(cancellationToken);
        Assert.True(transport.HasPipe);

        await transport.AbortAsync();
        await WaitForStateAsync(
            client,
            MqttZeroClientState.Disconnected,
            cancellationToken);
        await client.ConnectAsync(cancellationToken);

        byte[] payload = Encoding.UTF8.GetBytes("reconnected");
        await client.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "test/reconnect",
                Payload = new ReadOnlySequence<byte>(payload),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
            },
            cancellationToken);
        MqttZeroClientMessageContext received = await sink
            .ReadAsync(cancellationToken)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Assert.Equal(payload, received.Payload.ToArray());
        await client.DisconnectAsync(cancellationToken: cancellationToken);
    }

    private static async Task WaitForStateAsync(
        IMqttZeroClient client,
        MqttZeroClientState expectedState,
        CancellationToken cancellationToken)
    {
        TimeSpan timeout = TimeSpan.FromSeconds(10);
        long start = Environment.TickCount64;
        while (client.State != expectedState)
        {
            if (Environment.TickCount64 - start > timeout.TotalMilliseconds)
            {
                MqttZeroClientDiagnosticsSnapshot snapshot = client.GetDiagnostics();
                throw new TimeoutException(
                    $"The client did not reach {expectedState} within {timeout}: " +
                    $"state={snapshot.State}, " +
                    $"error={snapshot.LastError ?? "<none>"}.");
            }

            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
        }
    }
}
