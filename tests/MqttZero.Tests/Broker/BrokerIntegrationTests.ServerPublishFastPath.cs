using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MQTTnet;
using MqttZero.Protocol;
using MqttZero.Memory;
using MqttZero.Server;
using MqttZero.Server.Observers;
using MqttZero.Server.Storage;
using MqttZero.Tests.Support;
using System.Buffers;
using System.Collections.Concurrent;
using MqttQualityOfServiceLevel = MqttZero.Protocol.MqttQualityOfServiceLevel;

namespace MqttZero.Tests.Broker;

public sealed partial class BrokerIntegrationTests
{
    private const string ServerPublishFanoutTopic = "server-publish/fanout";
    private const string ServerPublishConcurrentFilter = "server-publish/concurrent/#";
    private const int ServerPublishLargePayloadSize = 64 * 1024;

    /// <summary>
    /// 无订阅者的服务端发布不应把借用租约整包复制成自有内存。
    /// </summary>
    [Fact(Timeout = 30_000)]
    public async Task ServerPublishWithoutSubscribersDoesNotCopyTheLease()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        NotConsumedProbe observer = new();
        MqttZeroBroker broker = CreateBrokerWithDeliveryObserver(
            new MqttZeroOptions(),
            observer,
            out TrackingArrayPool arrayPool);
        await broker.StartAsync(cancellationToken);
        try
        {
            observer.SnapshotSource = () =>
                arrayPool.OutstandingBytes;
            long before = arrayPool.OutstandingBytes;
            byte[] payload = new byte[ServerPublishLargePayloadSize];
            Random.Shared.NextBytes(payload);

            await broker.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = "server-publish/no-subscribers",
                    Payload = new ReadOnlySequence<byte>(payload),
                    Properties = new MqttPublishProperties
                    {
                        MessageExpiryInterval = 30,
                        CorrelationData = new byte[] { 9, 8, 7 },
                        UserProperties = [new MqttUserProperty("trace", "no-subscriber")]
                    }
                },
                cancellationToken);

            Assert.Equal(1, observer.Calls);
            Assert.True(observer.RentedBytesAtCallback < 1024);
            Assert.Equal(before, arrayPool.OutstandingBytes);
        }
        finally
        {
            await broker.DisposeAsync();
        }
    }

    /// <summary>
    /// 有订阅者时，借用 scratch 缓冲区的内容必须在首次入队后被完整拥有。
    /// </summary>
    [Theory(Timeout = 60_000)]
    [InlineData(1)]
    [InlineData(10)]
    public async Task ServerPublishDeliversTheScratchContentToEverySubscriber(
        int subscriberCount)
    {
        int port = GetFreePort();
        await using WebApplication app = await StartTcpBrokerAsync(port);
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        MqttClientFactory factory = new();
        List<IMqttClient> clients = [];
        List<TaskCompletionSource<MqttApplicationMessage>> received = [];
        try
        {
            for (int index = 0; index < subscriberCount; index++)
            {
                IMqttClient client = factory.CreateMqttClient();
                clients.Add(client);
                TaskCompletionSource<MqttApplicationMessage> receivedMessage = new(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                received.Add(receivedMessage);
                client.ApplicationMessageReceivedAsync += eventArgs =>
                {
                    receivedMessage.TrySetResult(eventArgs.ApplicationMessage);
                    return Task.CompletedTask;
                };
                await client.ConnectAsync(
                    CreateClientOptions(port, $"server-publish-subscriber-{index}"),
                    cancellationToken);
                await client.SubscribeAsync(
                    CreateSubscribeOptions(ServerPublishFanoutTopic),
                    cancellationToken);
            }

            byte[] payload = new byte[ServerPublishLargePayloadSize];
            for (int index = 0; index < payload.Length; index++)
            {
                payload[index] = (byte)(index * 31);
            }

            MqttZeroBroker broker = app.Services.GetRequiredService<MqttZeroBroker>();
            await broker.PublishAsync(
                new MqttZeroPublishMessage
                {
                    Topic = ServerPublishFanoutTopic,
                    Payload = new ReadOnlySequence<byte>(payload),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce,
                    Properties = new MqttPublishProperties
                    {
                        MessageExpiryInterval = 30,
                        ContentType = "application/octet-stream",
                        CorrelationData = new byte[] { 1, 2, 3, 4 },
                        UserProperties =
                        [
                            new MqttUserProperty("trace", "fanout"),
                            new MqttUserProperty("index", "0")
                        ]
                    }
                },
                cancellationToken);

            foreach (TaskCompletionSource<MqttApplicationMessage> item in received)
            {
                MqttApplicationMessage message = await item.Task.WaitAsync(
                    TimeSpan.FromSeconds(10),
                    cancellationToken);
                Assert.Equal(payload, message.Payload.ToArray());
                Assert.Equal("application/octet-stream", message.ContentType);
                Assert.Equal(new byte[] { 1, 2, 3, 4 }, message.CorrelationData);
                Assert.Equal(30u, message.MessageExpiryInterval);
                Assert.Equal(2, message.UserProperties.Count);
                Assert.Equal("trace", message.UserProperties[0].Name);
                Assert.Equal(
                    "fanout",
                    MQTTnet.Packets.MqttUserPropertyExtensions.ReadValueAsString(
                        message.UserProperties[0]));
                Assert.Equal("index", message.UserProperties[1].Name);
                Assert.Equal(
                    "0",
                    MQTTnet.Packets.MqttUserPropertyExtensions.ReadValueAsString(
                        message.UserProperties[1]));
            }
        }
        finally
        {
            foreach (IMqttClient client in clients)
            {
                await client.DisconnectAsync(cancellationToken: cancellationToken);
                client.Dispose();
            }
        }
    }

    /// <summary>
    /// 并发发布时 scratch 缓冲区必须在路由完成后才归还，内容不得串写。
    /// </summary>
    [Fact(Timeout = 60_000)]
    public async Task ConcurrentServerPublishesKeepTheirScratchContent()
    {
        const int messageCount = 100;
        const int subscriberCount = 2;
        int port = GetFreePort();
        await using WebApplication app = await StartTcpBrokerAsync(port);
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        MqttClientFactory factory = new();
        List<IMqttClient> clients = [];
        List<ConcurrentDictionary<string, byte[]>> received = [];
        try
        {
            for (int index = 0; index < subscriberCount; index++)
            {
                IMqttClient client = factory.CreateMqttClient();
                clients.Add(client);
                ConcurrentDictionary<string, byte[]> messages = new(StringComparer.Ordinal);
                received.Add(messages);
                client.ApplicationMessageReceivedAsync += eventArgs =>
                {
                    messages[eventArgs.ApplicationMessage.Topic] =
                        eventArgs.ApplicationMessage.Payload.ToArray();
                    return Task.CompletedTask;
                };
                await client.ConnectAsync(
                    CreateClientOptions(port, $"server-publish-concurrent-{index}"),
                    cancellationToken);
                await client.SubscribeAsync(
                    CreateSubscribeOptions(ServerPublishConcurrentFilter),
                    cancellationToken);
            }

            Dictionary<string, byte[]> expected = new(StringComparer.Ordinal);
            for (int index = 0; index < messageCount; index++)
            {
                byte[] payload = new byte[512];
                for (int offset = 0; offset < payload.Length; offset++)
                {
                    payload[offset] = (byte)(index + offset);
                }

                expected[$"server-publish/concurrent/{index}"] = payload;
            }

            MqttZeroBroker broker = app.Services.GetRequiredService<MqttZeroBroker>();
            Task[] publishes = new Task[messageCount];
            for (int index = 0; index < messageCount; index++)
            {
                string topic = $"server-publish/concurrent/{index}";
                byte[] payload = expected[topic];
                publishes[index] = broker.PublishAsync(
                    new MqttZeroPublishMessage
                    {
                        Topic = topic,
                        Payload = new ReadOnlySequence<byte>(payload),
                        QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
                    },
                    cancellationToken).AsTask();
            }

            await Task.WhenAll(publishes).WaitAsync(
                TimeSpan.FromSeconds(30),
                cancellationToken);

            foreach (ConcurrentDictionary<string, byte[]> messages in received)
            {
                await WaitUntilAsync(
                    () => messages.Count == messageCount,
                    cancellationToken);
                Assert.Equal(messageCount, messages.Count);
                foreach (KeyValuePair<string, byte[]> pair in expected)
                {
                    Assert.True(messages.TryGetValue(pair.Key, out byte[]? actual));
                    Assert.Equal(pair.Value, actual);
                }
            }
        }
        finally
        {
            foreach (IMqttClient client in clients)
            {
                await client.DisconnectAsync(cancellationToken: cancellationToken);
                client.Dispose();
            }
        }
    }

    private static MqttZeroBroker CreateBrokerWithDeliveryObserver(
        MqttZeroOptions options,
        IMqttZeroDeliveryObserver observer,
        out TrackingArrayPool arrayPool)
    {
        arrayPool = new TrackingArrayPool();
        MqttZeroBroker broker = new(
            Options.Create(options),
            TimeProvider.System,
            NullLogger<MqttZeroBroker>.Instance,
            [],
            [],
            [],
            [],
            [],
            [observer],
            new MqttZeroNoopSessionStore(),
            new MqttZeroNoopMessageStore(),
            new MqttZeroNoopRetainedMessageStore(),
            new MqttZeroDefaultArrayPoolFactory());
        broker.UseArrayPool(arrayPool);
        return broker;
    }

    private sealed class NotConsumedProbe : IMqttZeroDeliveryObserver
    {
        private int _calls;
        private long _rentedBytesAtCallback = -1;

        public Func<long>? SnapshotSource { get; set; }

        public int Calls
        {
            get
            {
                return Volatile.Read(ref _calls);
            }
        }

        public long RentedBytesAtCallback
        {
            get
            {
                return Volatile.Read(ref _rentedBytesAtCallback);
            }
        }

        public ValueTask OnMessageEnqueuedAsync(
            MqttZeroMessageEnqueuedContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask OnMessageDroppedAsync(
            MqttZeroMessageDroppedContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask OnQueueMessageOverwrittenAsync(
            MqttZeroQueueMessageOverwrittenContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask OnMessageNotConsumedAsync(
            MqttZeroMessageNotConsumedContext context,
            CancellationToken cancellationToken)
        {
            Func<long>? source = SnapshotSource;
            Volatile.Write(
                ref _rentedBytesAtCallback,
                source == null ? -1 : source());
            Interlocked.Increment(ref _calls);
            return ValueTask.CompletedTask;
        }
    }
}
