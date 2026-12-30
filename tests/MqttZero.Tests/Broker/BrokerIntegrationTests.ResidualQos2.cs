using MqttZero.Protocol;
using MqttZero.AspNetCore;
using MqttZero.Server;
using MqttZero.Server.Observers;
using MqttZero.Server.Sessions;
using MqttZero.Server.Storage;
using Microsoft.AspNetCore.Hosting;
using MQTTnet;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Net;
using System.Net.Sockets;

namespace MqttZero.Tests.Broker
{
    public sealed partial class BrokerIntegrationTests
    {
        [Fact(Timeout = 30_000)]
        public async Task MaxAwaitingPubRelIsIndependentFromOutboundInflight()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(
                port,
                options =>
                {
                    options.MaxInflight = 100;
                    options.MaxAwaitingPubRel = 1;
                });
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                TestContext.Current.CancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>("awaiting-rel"u8.ToArray())
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>("awaiting/rel"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("value"u8.ToArray()),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.ExactlyOnce,
                    PacketIdentifier = 1
                },
                TestContext.Current.CancellationToken);
            MqttPubRecPacket accepted = Assert.IsType<MqttPubRecPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            Assert.Equal(MqttReasonCode.Success, accepted.ReasonCode);

            await SendPacketAsync(
                stream,
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>("awaiting/rel"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("value"u8.ToArray()),
                    QualityOfServiceLevel = MqttQualityOfServiceLevel.ExactlyOnce,
                    PacketIdentifier = 2
                },
                TestContext.Current.CancellationToken);
            MqttPubRecPacket exceeded = Assert.IsType<MqttPubRecPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            Assert.Equal(MqttReasonCode.ReceiveMaximumExceeded, exceeded.ReasonCode);
        }

        [Fact(Timeout = 30_000)]
        public async Task UnknownInboundPubRelReturnsPacketIdentifierNotFound()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                TestContext.Current.CancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>("unknown-pubrel"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPubRelPacket
                {
                    PacketIdentifier = 99
                },
                TestContext.Current.CancellationToken);

            MqttPubCompPacket completion = Assert.IsType<MqttPubCompPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            Assert.Equal(
                MqttReasonCode.PacketIdentifierNotFound,
                completion.ReasonCode);
            await app.StopAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 30_000)]
        public async Task Qos2PubRelEnqueuesDeliveryOnceAndCompletes()
        {
            int port = GetFreePort();
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(kestrel =>
                kestrel.Listen(
                    IPAddress.Loopback,
                    port,
                    listen => listen.UseMqttZero()));
            builder.Services
                .AddMqttZero(options => options.EventLoopShardCount = 1)
                .AddDeliveryObserver<CountingDeliveryObserver>();
            await using WebApplication app = builder.Build();
            await app.StartAsync(TestContext.Current.CancellationToken);
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            CountingDeliveryObserver.Reset();

            using TcpClient subscriber = new();
            await subscriber.ConnectAsync(
                IPAddress.Loopback,
                port,
                cancellationToken);
            NetworkStream subscriberStream = subscriber.GetStream();
            await ConnectRawSubscriberAsync(
                subscriberStream,
                "order-qos2-subscriber",
                "order/qos2",
                MqttQualityOfServiceLevel.ExactlyOnce,
                cancellationToken);

            using TcpClient publisher = new();
            await publisher.ConnectAsync(
                IPAddress.Loopback,
                port,
                cancellationToken);
            NetworkStream publisherStream = publisher.GetStream();
            await SendPacketAsync(
                publisherStream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>(
                        "order-qos2-publisher"u8.ToArray()),
                    ProtocolVersion = MqttProtocolVersion.V500
                },
                cancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(publisherStream, cancellationToken));

            await SendPacketAsync(
                publisherStream,
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>(
                        "order/qos2"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("value"u8.ToArray()),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.ExactlyOnce,
                    PacketIdentifier = 7
                },
                cancellationToken);
            _ = Assert.IsType<MqttPubRecPacket>(
                await ReadPacketAsync(publisherStream, cancellationToken));

            await SendPacketAsync(
                publisherStream,
                new MqttPubRelPacket
                {
                    PacketIdentifier = 7,
                    ReasonCode = MqttReasonCode.Success
                },
                cancellationToken);
            MqttPubCompPacket pubComp = Assert.IsType<MqttPubCompPacket>(
                await ReadPacketAsync(publisherStream, cancellationToken));

            Assert.Equal(MqttReasonCode.Success, pubComp.ReasonCode);
            Assert.Equal(1, CountingDeliveryObserver.EnqueuedCount);
        }

        [Fact(Timeout = 30_000)]
        public async Task DeliversQos2OnFirstPublishBeforePubRel()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            MqttClientFactory factory = new();
            using MQTTnet.IMqttClient subscriber = factory.CreateMqttClient();
            TaskCompletionSource<bool> delivered = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            int deliveries = 0;
            subscriber.ApplicationMessageReceivedAsync += _ =>
            {
                Interlocked.Increment(ref deliveries);
                delivered.TrySetResult(true);
                return Task.CompletedTask;
            };
            await subscriber.ConnectAsync(
                CreateClientOptions(port, "early-qos2-subscriber"),
                cancellationToken);
            await subscriber.SubscribeAsync(
                new MQTTnet.MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter("early/qos2")
                    .Build(),
                cancellationToken);

            using TcpClient publisher = new();
            await publisher.ConnectAsync(
                IPAddress.Loopback,
                port,
                cancellationToken);
            NetworkStream stream = publisher.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>(
                        "early-qos2-publisher"u8.ToArray()),
                    CleanStart = true
                },
                cancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, cancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>(
                        "early/qos2"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("early"u8.ToArray()),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.ExactlyOnce,
                    PacketIdentifier = 42
                },
                cancellationToken);
            _ = Assert.IsType<MqttPubRecPacket>(
                await ReadPacketAsync(stream, cancellationToken));

            _ = await delivered.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                cancellationToken);

            await SendPacketAsync(
                stream,
                new MqttPubRelPacket
                {
                    PacketIdentifier = 42,
                    ReasonCode = MqttReasonCode.Success
                },
                cancellationToken);
            _ = Assert.IsType<MqttPubCompPacket>(
                await ReadPacketAsync(stream, cancellationToken));
            await Task.Delay(TimeSpan.FromMilliseconds(250), cancellationToken);
            Assert.Equal(1, Volatile.Read(ref deliveries));
        }

        [Fact(Timeout = 30_000)]
        public async Task RetainedQos2WaitsForPubRelBeforeDelivery()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            MqttClientFactory factory = new();
            using MQTTnet.IMqttClient subscriber = factory.CreateMqttClient();
            TaskCompletionSource<bool> delivered = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            subscriber.ApplicationMessageReceivedAsync += _ =>
            {
                delivered.TrySetResult(true);
                return Task.CompletedTask;
            };
            await subscriber.ConnectAsync(
                CreateClientOptions(port, "retained-qos2-subscriber"),
                cancellationToken);
            await subscriber.SubscribeAsync(
                new MQTTnet.MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter("retained/qos2")
                    .Build(),
                cancellationToken);

            using TcpClient publisher = new();
            await publisher.ConnectAsync(
                IPAddress.Loopback,
                port,
                cancellationToken);
            NetworkStream stream = publisher.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>(
                        "retained-qos2-publisher"u8.ToArray()),
                    CleanStart = true
                },
                cancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, cancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPublishPacket
                {
                    TopicName = new ReadOnlySequence<byte>(
                        "retained/qos2"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("retained"u8.ToArray()),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.ExactlyOnce,
                    Retain = true,
                    PacketIdentifier = 43
                },
                cancellationToken);
            _ = Assert.IsType<MqttPubRecPacket>(
                await ReadPacketAsync(stream, cancellationToken));

            await Task.Delay(TimeSpan.FromMilliseconds(300), cancellationToken);
            Assert.False(delivered.Task.IsCompleted);

            await SendPacketAsync(
                stream,
                new MqttPubRelPacket
                {
                    PacketIdentifier = 43,
                    ReasonCode = MqttReasonCode.Success
                },
                cancellationToken);
            _ = Assert.IsType<MqttPubCompPacket>(
                await ReadPacketAsync(stream, cancellationToken));
            _ = await delivered.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                cancellationToken);
        }

        private sealed class CountingDeliveryObserver : IMqttZeroDeliveryObserver
        {
            private static int EnqueuedTotal;

            public static int EnqueuedCount
            {
                get
                {
                    return Volatile.Read(ref EnqueuedTotal);
                }
            }

            public static void Reset()
            {
                Volatile.Write(ref EnqueuedTotal, 0);
            }

            public ValueTask OnMessageEnqueuedAsync(
                MqttZeroMessageEnqueuedContext context,
                CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref EnqueuedTotal);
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
                return ValueTask.CompletedTask;
            }
        }

        [Fact(Timeout = 30_000)]
        public async Task ErrorPubRecReleasesOutboundQos2Message()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttZeroBroker broker = app.Services.GetRequiredService<MqttZeroBroker>();
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                TestContext.Current.CancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>("failed-pubrec"u8.ToArray()),
                    CleanStart = false,
                    SessionExpiryInterval = 60
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            await SendPacketAsync(
                stream,
                new MqttSubscribePacket
                {
                    PacketIdentifier = 1,
                    Subscriptions =
                    [
                        new MqttSubscriptionRequest
                        {
                            TopicFilter = new ReadOnlySequence<byte>(
                                "failed-pubrec/#"u8.ToArray()),
                            QualityOfServiceLevel =
                                MqttQualityOfServiceLevel.ExactlyOnce
                        }
                    ]
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttSubAckPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            await broker.PublishAsync(
                "failed-pubrec/value",
                new ReadOnlySequence<byte>("value"u8.ToArray()),
                MqttQualityOfServiceLevel.ExactlyOnce,
                false,
                TestContext.Current.CancellationToken);
            MqttPublishPacket publish = Assert.IsType<MqttPublishPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPubRecPacket
                {
                    PacketIdentifier = publish.PacketIdentifier,
                    ReasonCode = MqttReasonCode.NotAuthorized
                },
                TestContext.Current.CancellationToken);
            await Task.Delay(
                TimeSpan.FromMilliseconds(250),
                TestContext.Current.CancellationToken);

            MqttZeroSessionSnapshot session = Assert.Single(
                broker.GetSessionSnapshots(),
                current => current.ClientId == "failed-pubrec");
            Assert.Equal(0, session.InflightMessageCount);
            await app.StopAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 30_000)]
        public async Task DuplicatePubRecResendsPubRel()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttZeroBroker broker = app.Services.GetRequiredService<MqttZeroBroker>();
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                TestContext.Current.CancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>("duplicate-pubrec"u8.ToArray()),
                    CleanStart = false,
                    SessionExpiryInterval = 60
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            await SendPacketAsync(
                stream,
                new MqttSubscribePacket
                {
                    PacketIdentifier = 1,
                    Subscriptions =
                    [
                        new MqttSubscriptionRequest
                        {
                            TopicFilter = new ReadOnlySequence<byte>(
                                "duplicate-pubrec/#"u8.ToArray()),
                            QualityOfServiceLevel =
                                MqttQualityOfServiceLevel.ExactlyOnce
                        }
                    ]
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttSubAckPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            await broker.PublishAsync(
                "duplicate-pubrec/value",
                new ReadOnlySequence<byte>("value"u8.ToArray()),
                MqttQualityOfServiceLevel.ExactlyOnce,
                false,
                TestContext.Current.CancellationToken);
            MqttPublishPacket publish = Assert.IsType<MqttPublishPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            MqttPubRecPacket pubRec = new()
            {
                PacketIdentifier = publish.PacketIdentifier
            };

            await SendPacketAsync(stream, pubRec, TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttPubRelPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            await SendPacketAsync(stream, pubRec, TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttPubRelPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));
            await SendPacketAsync(
                stream,
                new MqttPubCompPacket
                {
                    PacketIdentifier = publish.PacketIdentifier
                },
                TestContext.Current.CancellationToken);

            await app.StopAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 30_000)]
        public async Task PipelinedPubRecAcknowledgementsPreservePacketOrder()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttZeroBroker broker = app.Services.GetRequiredService<MqttZeroBroker>();
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                TestContext.Current.CancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>(
                        "pipelined-pubrec"u8.ToArray())
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            await SendPacketAsync(
                stream,
                new MqttSubscribePacket
                {
                    PacketIdentifier = 1,
                    Subscriptions =
                    [
                        new MqttSubscriptionRequest
                        {
                            TopicFilter = new ReadOnlySequence<byte>(
                                "pipelined-pubrec/#"u8.ToArray()),
                            QualityOfServiceLevel =
                                MqttQualityOfServiceLevel.ExactlyOnce
                        }
                    ]
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttSubAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            await broker.PublishAsync(
                "pipelined-pubrec/one",
                new ReadOnlySequence<byte>("one"u8.ToArray()),
                MqttQualityOfServiceLevel.ExactlyOnce,
                false,
                TestContext.Current.CancellationToken);
            await broker.PublishAsync(
                "pipelined-pubrec/two",
                new ReadOnlySequence<byte>("two"u8.ToArray()),
                MqttQualityOfServiceLevel.ExactlyOnce,
                false,
                TestContext.Current.CancellationToken);
            MqttPublishPacket first = Assert.IsType<MqttPublishPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            MqttPublishPacket second = Assert.IsType<MqttPublishPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            await SendPacketsAsync(
                stream,
                new MqttPacket[]
                {
                    new MqttPubRecPacket
                    {
                        PacketIdentifier = second.PacketIdentifier,
                        ReasonCode = MqttReasonCode.Success
                    },
                    new MqttPubRecPacket
                    {
                        PacketIdentifier = first.PacketIdentifier,
                        ReasonCode = MqttReasonCode.Success
                    }
                },
                TestContext.Current.CancellationToken);

            MqttPubRelPacket firstCompletion = Assert.IsType<MqttPubRelPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            MqttPubRelPacket secondCompletion = Assert.IsType<MqttPubRelPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            Assert.Equal(second.PacketIdentifier, firstCompletion.PacketIdentifier);
            Assert.Equal(first.PacketIdentifier, secondCompletion.PacketIdentifier);

            await SendPacketsAsync(
                stream,
                new MqttPacket[]
                {
                    new MqttPubCompPacket
                    {
                        PacketIdentifier = second.PacketIdentifier
                    },
                    new MqttPubCompPacket
                    {
                        PacketIdentifier = first.PacketIdentifier
                    }
                },
                TestContext.Current.CancellationToken);
            await app.StopAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 30_000)]
        public async Task ConnectionCleanupWaitsForQueuedQos2Acknowledgements()
        {
            const string clientId = "cleanup-pipelined-pubrec";
            int port = GetFreePort();
            ControllableMessageStore messageStore = new();
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(kestrel =>
                kestrel.Listen(
                    IPAddress.Loopback,
                    port,
                    listen => listen.UseMqttZero()));
            builder.Services.AddSingleton<IMqttZeroMessageStore>(messageStore);
            builder.Services.AddMqttZero();
            await using WebApplication app = builder.Build();
            await app.StartAsync(TestContext.Current.CancellationToken);
            MqttZeroBroker broker = app.Services.GetRequiredService<MqttZeroBroker>();
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                TestContext.Current.CancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>(
                        "cleanup-pipelined-pubrec"u8.ToArray()),
                    CleanStart = false,
                    SessionExpiryInterval = 60
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            await SendPacketAsync(
                stream,
                new MqttSubscribePacket
                {
                    PacketIdentifier = 1,
                    Subscriptions =
                    [
                        new MqttSubscriptionRequest
                        {
                            TopicFilter = new ReadOnlySequence<byte>(
                                "cleanup-pubrec/#"u8.ToArray()),
                            QualityOfServiceLevel =
                                MqttQualityOfServiceLevel.ExactlyOnce
                        }
                    ]
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttSubAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            await broker.PublishAsync(
                "cleanup-pubrec/one",
                new ReadOnlySequence<byte>("one"u8.ToArray()),
                MqttQualityOfServiceLevel.ExactlyOnce,
                false,
                TestContext.Current.CancellationToken);
            await broker.PublishAsync(
                "cleanup-pubrec/two",
                new ReadOnlySequence<byte>("two"u8.ToArray()),
                MqttQualityOfServiceLevel.ExactlyOnce,
                false,
                TestContext.Current.CancellationToken);
            MqttPublishPacket first = Assert.IsType<MqttPublishPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            MqttPublishPacket second = Assert.IsType<MqttPublishPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            await SendPacketsAsync(
                stream,
                new MqttPacket[]
                {
                    new MqttPubRecPacket
                    {
                        PacketIdentifier = first.PacketIdentifier,
                        ReasonCode = MqttReasonCode.Success
                    },
                    new MqttPubRecPacket
                    {
                        PacketIdentifier = second.PacketIdentifier,
                        ReasonCode = MqttReasonCode.Success
                    }
                },
                TestContext.Current.CancellationToken);
            client.Dispose();

            using (CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    TestContext.Current.CancellationToken))
            {
                timeout.CancelAfter(TimeSpan.FromSeconds(2));
                while (broker.ConnectedClientCount != 0)
                {
                    await Task.Delay(
                        TimeSpan.FromMilliseconds(10),
                        timeout.Token);
                }
            }

            MqttZeroPersistedMessage[] persisted = messageStore.Messages
                .Where(message => message.ClientId == clientId)
                .ToArray();
            Assert.Equal(2, persisted.Length);
            Assert.All(
                persisted,
                message => Assert.Equal(
                    MqttZeroPersistedDeliveryState.AwaitPubComp,
                    message.State));
            await app.StopAsync(TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 30_000)]
        public async Task UnknownOutboundAcknowledgementsAreIgnored()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttZeroBroker broker = app.Services.GetRequiredService<MqttZeroBroker>();
            using TcpClient client = new();
            await client.ConnectAsync(
                IPAddress.Loopback,
                port,
                TestContext.Current.CancellationToken);
            NetworkStream stream = client.GetStream();
            await SendPacketAsync(
                stream,
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>("unknown-acks"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(stream, TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPubRecPacket
                {
                    PacketIdentifier = 50
                },
                TestContext.Current.CancellationToken);
            await SendPacketAsync(
                stream,
                new MqttPubCompPacket
                {
                    PacketIdentifier = 51
                },
                TestContext.Current.CancellationToken);
            await Task.Delay(
                TimeSpan.FromMilliseconds(250),
                TestContext.Current.CancellationToken);
            Assert.Equal(1, broker.ConnectedClientCount);
            await app.StopAsync(TestContext.Current.CancellationToken);
        }
    }
}
