using MqttZero.AspNetCore;
using MqttZero.Protocol;
using MqttZero.Server;
using MqttZero.Server.Interceptors;
using MqttZero.Server.Observers;
using MqttZero.Server.Sessions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;
using System.Buffers;
using System.Net;
using System.Net.Sockets;
using MqttQualityOfServiceLevel = MqttZero.Protocol.MqttQualityOfServiceLevel;

namespace MqttZero.Tests.Broker
{
    public sealed partial class BrokerIntegrationTests
    {
        [Fact(Timeout = 30_000)]
        public async Task RejectedSubscriptionDoesNotReceiveRetainedMessage()
        {
            int port = GetFreePort();
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(
                kestrel => kestrel.Listen(
                    IPAddress.Loopback,
                    port,
                    listen => listen.UseMqttZero()));
            builder.Services
                .AddMqttZero()
                .AddSubscribeInterceptor<RejectServerHardeningSubscriptionInterceptor>();
            await using WebApplication app = builder.Build();
            await app.StartAsync(TestContext.Current.CancellationToken);

            MqttClientFactory factory = new();
            using IMqttClient publisher = factory.CreateMqttClient();
            using IMqttClient subscriber = factory.CreateMqttClient();
            TaskCompletionSource<string> received = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            subscriber.ApplicationMessageReceivedAsync += eventArgs =>
            {
                received.TrySetResult(
                    eventArgs.ApplicationMessage.ConvertPayloadToString());
                return Task.CompletedTask;
            };

            await publisher.ConnectAsync(
                CreateClientOptions(port, "retained-denied-publisher"),
                TestContext.Current.CancellationToken);
            await publisher.PublishStringAsync(
                "retained-denied/value",
                "must-not-leak",
                MQTTnet.Protocol.MqttQualityOfServiceLevel.AtMostOnce,
                retain: true,
                cancellationToken: TestContext.Current.CancellationToken);

            await subscriber.ConnectAsync(
                CreateClientOptions(port, "retained-denied-subscriber"),
                TestContext.Current.CancellationToken);
            MqttClientSubscribeResult result = await subscriber.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter("retained-denied/#")
                    .Build(),
                TestContext.Current.CancellationToken);

            Assert.Equal(
                MqttClientSubscribeResultCode.NotAuthorized,
                Assert.Single(result.Items).ResultCode);
            await Task.Delay(
                TimeSpan.FromMilliseconds(500),
                TestContext.Current.CancellationToken);
            Assert.False(received.Task.IsCompleted);
            MqttZeroSessionSnapshot session = Assert.Single(
                app.Services.GetRequiredService<MqttZeroBroker>()
                    .GetSessionSnapshots(),
                item => item.ClientId == "retained-denied-subscriber");
            Assert.Equal(0, session.SubscriptionCount);
        }

        [Fact(Timeout = 30_000)]
        public async Task WrongDirectionPacketClosesConnectionWithProtocolError()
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
                    ClientId = new ReadOnlySequence<byte>(
                        "wrong-direction-client"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPingRespPacket(),
                TestContext.Current.CancellationToken);
            using CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    TestContext.Current.CancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            MqttDisconnectPacket disconnect = Assert.IsType<MqttDisconnectPacket>(
                await ReadPacketAsync(stream, timeout.Token));

            Assert.Equal(MqttReasonCode.ProtocolError, disconnect.ReasonCode);
        }

        [Fact(Timeout = 30_000)]
        public async Task DisconnectWithWillPublishesWillAndReportsReason()
        {
            int port = GetFreePort();
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(
                kestrel => kestrel.Listen(
                    IPAddress.Loopback,
                    port,
                    listen => listen.UseMqttZero()));
            builder.Services.AddSingleton<ServerHardeningConnectionRecorder>();
            builder.Services
                .AddMqttZero()
                .AddConnectionObserver<ServerHardeningConnectionObserver>();
            await using WebApplication app = builder.Build();
            await app.StartAsync(TestContext.Current.CancellationToken);

            MqttClientFactory factory = new();
            using IMqttClient watcher = factory.CreateMqttClient();
            TaskCompletionSource<string> willReceived = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            watcher.ApplicationMessageReceivedAsync += eventArgs =>
            {
                willReceived.TrySetResult(
                    eventArgs.ApplicationMessage.ConvertPayloadToString());
                return Task.CompletedTask;
            };
            await watcher.ConnectAsync(
                CreateClientOptions(port, "disconnect-will-watcher"),
                TestContext.Current.CancellationToken);
            await watcher.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter("disconnect-will/#")
                    .Build(),
                TestContext.Current.CancellationToken);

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
                        "disconnect-with-will-client"u8.ToArray()),
                    CleanStart = true,
                    HasWill = true,
                    WillTopic = new ReadOnlySequence<byte>(
                        "disconnect-will/value"u8.ToArray()),
                    WillPayload = new ReadOnlySequence<byte>(
                        "requested"u8.ToArray()),
                    WillQualityOfServiceLevel =
                        MqttQualityOfServiceLevel.AtLeastOnce
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            await SendPacketAsync(
                stream,
                new MqttDisconnectPacket
                {
                    ReasonCode = MqttReasonCode.DisconnectWithWill
                },
                TestContext.Current.CancellationToken);

            Assert.Equal(
                "requested",
                await willReceived.Task.WaitAsync(
                    TimeSpan.FromSeconds(5),
                    TestContext.Current.CancellationToken));
            ServerHardeningConnectionRecorder recorder =
                app.Services.GetRequiredService<ServerHardeningConnectionRecorder>();
            MqttZeroBrokerClientDisconnectedContext disconnected =
                await recorder.Disconnected.Task.WaitAsync(
                    TimeSpan.FromSeconds(5),
                    TestContext.Current.CancellationToken);
            Assert.Equal(
                MqttReasonCode.DisconnectWithWill,
                disconnected.ReasonCode);
        }

        [Fact(Timeout = 30_000)]
        public async Task UnknownOutboundPubRecReturnsPacketIdentifierNotFound()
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
                    ClientId = new ReadOnlySequence<byte>(
                        "unknown-pubrec-client"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPubRecPacket
                {
                    PacketIdentifier = 99,
                    ReasonCode = MqttReasonCode.Success
                },
                TestContext.Current.CancellationToken);
            using CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    TestContext.Current.CancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            MqttPubRelPacket release = Assert.IsType<MqttPubRelPacket>(
                await ReadPacketAsync(stream, timeout.Token));

            Assert.Equal(99, release.PacketIdentifier);
            Assert.Equal(
                MqttReasonCode.PacketIdentifierNotFound,
                release.ReasonCode);
        }

        [Fact(Timeout = 30_000)]
        public async Task SharedSubscriptionWithNoLocalClosesWithProtocolError()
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
                    ClientId = new ReadOnlySequence<byte>(
                        "shared-no-local-client"u8.ToArray()),
                    CleanStart = true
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
                                "$share/group/shared/no-local"u8.ToArray()),
                            NoLocal = true
                        }
                    ]
                },
                TestContext.Current.CancellationToken);
            using CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    TestContext.Current.CancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            MqttDisconnectPacket disconnect = Assert.IsType<MqttDisconnectPacket>(
                await ReadPacketAsync(stream, timeout.Token));

            Assert.Equal(MqttReasonCode.ProtocolError, disconnect.ReasonCode);
        }

        [Fact(Timeout = 30_000)]
        public async Task OversizedSubAckClosesWithoutCommittingSubscription()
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
                        "oversized-suback-client"u8.ToArray()),
                    CleanStart = false,
                    SessionExpiryInterval = 60,
                    MaximumPacketSize = 32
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
                    Subscriptions = Enumerable.Range(0, 40)
                        .Select(index => new MqttSubscriptionRequest
                        {
                            TopicFilter = new ReadOnlySequence<byte>(
                                System.Text.Encoding.UTF8.GetBytes(
                                    $"oversized/{index}"))
                        })
                        .ToList()
                },
                TestContext.Current.CancellationToken);
            using CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    TestContext.Current.CancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            MqttPacket? packet = await ReadPacketOrEndAsync(stream, timeout.Token);
            Assert.True(
                packet == null || packet is MqttDisconnectPacket,
                $"Unexpected packet type '{packet?.PacketType}'.");
            await WaitForSessionDisconnectedAsync(
                broker,
                "oversized-suback-client",
                TestContext.Current.CancellationToken);

            MqttZeroSessionSnapshot session = Assert.Single(
                broker.GetSessionSnapshots(),
                item => item.ClientId == "oversized-suback-client");
            Assert.Equal(0, session.SubscriptionCount);
        }

        [Fact(Timeout = 30_000)]
        public async Task OversizedUnsubAckClosesWithoutRemovingSubscriptions()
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
                        "oversized-unsuback-client"u8.ToArray()),
                    CleanStart = false,
                    SessionExpiryInterval = 60,
                    MaximumPacketSize = 32
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            for (int index = 0; index < 40; index++)
            {
                await SendPacketAsync(
                    stream,
                    new MqttSubscribePacket
                    {
                        PacketIdentifier = (ushort)(index + 1),
                        Subscriptions =
                        [
                            new MqttSubscriptionRequest
                            {
                                TopicFilter = new ReadOnlySequence<byte>(
                                    System.Text.Encoding.UTF8.GetBytes(
                                        $"oversized-unsub/{index}"))
                            }
                        ]
                    },
                    TestContext.Current.CancellationToken);
                _ = Assert.IsType<MqttSubAckPacket>(
                    await ReadPacketAsync(
                        stream,
                        TestContext.Current.CancellationToken));
            }

            await SendPacketAsync(
                stream,
                new MqttUnsubscribePacket
                {
                    PacketIdentifier = 20,
                    TopicFilters = Enumerable.Range(0, 40)
                        .Select(index => new ReadOnlySequence<byte>(
                            System.Text.Encoding.UTF8.GetBytes(
                                $"oversized-unsub/{index}")))
                        .ToList()
                },
                TestContext.Current.CancellationToken);
            using CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    TestContext.Current.CancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            MqttPacket? packet = await ReadPacketOrEndAsync(stream, timeout.Token);
            Assert.True(
                packet == null || packet is MqttDisconnectPacket,
                $"Unexpected packet type '{packet?.PacketType}'.");
            await WaitForSessionDisconnectedAsync(
                broker,
                "oversized-unsuback-client",
                TestContext.Current.CancellationToken);

            MqttZeroSessionSnapshot session = Assert.Single(
                broker.GetSessionSnapshots(),
                item => item.ClientId == "oversized-unsuback-client");
            Assert.Equal(40, session.SubscriptionCount);
        }

        [Fact(Timeout = 30_000)]
        public async Task PublishInterceptorReasonStringIsReturnedInAcknowledgements()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartServerHardeningBrokerAsync(
                port,
                builder => builder
                    .AddPublishInterceptor<ServerHardeningPublishReasonInterceptor>());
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
                        "publish-reason-client"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPublishPacket
                {
                    PacketIdentifier = 7,
                    TopicName = new ReadOnlySequence<byte>(
                        "server-hardening/reason-qos1"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("first"u8.ToArray()),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.AtLeastOnce
                },
                TestContext.Current.CancellationToken);
            MqttPubAckPacket pubAck = Assert.IsType<MqttPubAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            Assert.Equal(MqttReasonCode.NotAuthorized, pubAck.ReasonCode);
            Assert.Equal("blocked", pubAck.ReasonString);

            await SendPacketAsync(
                stream,
                new MqttPublishPacket
                {
                    PacketIdentifier = 8,
                    TopicName = new ReadOnlySequence<byte>(
                        "server-hardening/reason-qos2"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("second"u8.ToArray()),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.ExactlyOnce
                },
                TestContext.Current.CancellationToken);
            MqttPubRecPacket pubRec = Assert.IsType<MqttPubRecPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            Assert.Equal(MqttReasonCode.NotAuthorized, pubRec.ReasonCode);
            Assert.Equal("blocked", pubRec.ReasonString);
        }

        [Fact(Timeout = 30_000)]
        public async Task PublishInterceptorCloseReasonStringIsReturnedInDisconnect()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartServerHardeningBrokerAsync(
                port,
                builder => builder
                    .AddPublishInterceptor<ServerHardeningPublishCloseInterceptor>());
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
                        "publish-close-reason-client"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            await SendPacketAsync(
                stream,
                new MqttPublishPacket
                {
                    PacketIdentifier = 9,
                    TopicName = new ReadOnlySequence<byte>(
                        "server-hardening/close"u8.ToArray()),
                    Payload = new ReadOnlySequence<byte>("close"u8.ToArray()),
                    QualityOfServiceLevel =
                        MqttQualityOfServiceLevel.AtLeastOnce
                },
                TestContext.Current.CancellationToken);
            MqttDisconnectPacket disconnect = Assert.IsType<MqttDisconnectPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            Assert.Equal(MqttReasonCode.NotAuthorized, disconnect.ReasonCode);
            Assert.Equal("closed", disconnect.ReasonString);
        }

        [Fact(Timeout = 30_000)]
        public async Task SubAckReasonStringIsReturnedOnlyForConsistentFailures()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartServerHardeningBrokerAsync(
                port,
                builder => builder
                    .AddSubscribeInterceptor<
                        ServerHardeningSubscribeReasonInterceptor>());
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
                        "subscribe-reason-client"u8.ToArray()),
                    CleanStart = true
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
                        CreateSubscription("allowed/#"),
                        CreateSubscription("blocked-a/#"),
                        CreateSubscription("blocked-b/#")
                    ]
                },
                TestContext.Current.CancellationToken);
            MqttSubAckPacket consistent = Assert.IsType<MqttSubAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            Assert.Equal("blocked", consistent.ReasonString);

            await SendPacketAsync(
                stream,
                new MqttSubscribePacket
                {
                    PacketIdentifier = 2,
                    Subscriptions =
                    [
                        CreateSubscription("conflict-a/#"),
                        CreateSubscription("conflict-b/#")
                    ]
                },
                TestContext.Current.CancellationToken);
            MqttSubAckPacket conflict = Assert.IsType<MqttSubAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            Assert.Null(conflict.ReasonString);
        }

        [Fact(Timeout = 30_000)]
        public async Task ConnectionCallbacksReceiveCancelableTokens()
        {
            int port = GetFreePort();
            ServerHardeningCallbackRecorder recorder = new();
            await using WebApplication app = await StartServerHardeningBrokerAsync(
                port,
                builder =>
                {
                    builder
                        .AddConnectionInterceptor<
                            ServerHardeningTokenConnectionInterceptor>()
                        .AddConnectionObserver<
                            ServerHardeningTokenConnectionObserver>();
                },
                services => services.AddSingleton(recorder));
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
                        "callback-token-client"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));
            await SendPacketAsync(
                stream,
                new MqttDisconnectPacket(),
                TestContext.Current.CancellationToken);
            await recorder.Disconnected.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                TestContext.Current.CancellationToken);
            await recorder.Intercepted.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                TestContext.Current.CancellationToken);

            Assert.True(recorder.InterceptorTokenCanBeCanceled);
            Assert.True(recorder.ConnectedTokenCanBeCanceled);
            Assert.True(recorder.DisconnectedTokenCanBeCanceled);
        }

        [Fact(Timeout = 30_000)]
        public async Task ConcurrentDisposeWaitsForInProgressDisposal()
        {
            int port = GetFreePort();
            ServerHardeningBlockingDisconnectObserver.Reset();
            await using WebApplication app = await StartServerHardeningBrokerAsync(
                port,
                builder => builder
                    .AddConnectionObserver<
                        ServerHardeningBlockingDisconnectObserver>());
            MqttZeroBroker broker =
                app.Services.GetRequiredService<MqttZeroBroker>();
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
                        "concurrent-dispose-client"u8.ToArray()),
                    CleanStart = true
                },
                TestContext.Current.CancellationToken);
            _ = Assert.IsType<MqttConnAckPacket>(
                await ReadPacketAsync(
                    stream,
                    TestContext.Current.CancellationToken));

            ValueTask firstDispose = broker.DisposeAsync();
            await ServerHardeningBlockingDisconnectObserver.DisconnectedStarted
                .Task.WaitAsync(
                    TimeSpan.FromSeconds(5),
                    TestContext.Current.CancellationToken);
            ValueTask secondDispose = broker.DisposeAsync();
            Assert.False(secondDispose.IsCompleted);
            ServerHardeningBlockingDisconnectObserver.Release();
            await firstDispose;
            await secondDispose;
        }

        private sealed class RejectServerHardeningSubscriptionInterceptor
            : IMqttZeroSubscribeInterceptor
        {
            public ValueTask<MqttZeroInterceptionResult> InterceptAsync(
                MqttZeroSubscribeContext context,
                CancellationToken cancellationToken)
            {
                return ValueTask.FromResult(
                    MqttZeroInterceptionResult.Consume);
            }
        }

        private sealed class ServerHardeningConnectionRecorder
        {
            public TaskCompletionSource<MqttZeroBrokerClientDisconnectedContext>
                Disconnected
            { get; } = new(
                    TaskCreationOptions.RunContinuationsAsynchronously);
        }

        private sealed class ServerHardeningCallbackRecorder
        {
            public bool InterceptorTokenCanBeCanceled { get; set; }
            public bool ConnectedTokenCanBeCanceled { get; set; }
            public bool DisconnectedTokenCanBeCanceled { get; set; }
            public TaskCompletionSource<bool> Intercepted { get; } = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource<bool> Disconnected { get; } = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
        }

        private sealed class ServerHardeningTokenConnectionInterceptor
            : IMqttZeroConnectionInterceptor
        {
            private readonly ServerHardeningCallbackRecorder _recorder;

            public ServerHardeningTokenConnectionInterceptor(
                ServerHardeningCallbackRecorder recorder)
            {
                _recorder = recorder;
            }

            public ValueTask<MqttZeroConnectionInterceptionResult> InterceptAsync(
                MqttZeroConnectionContext context,
                CancellationToken cancellationToken)
            {
                _recorder.InterceptorTokenCanBeCanceled =
                    cancellationToken.CanBeCanceled;
                _recorder.Intercepted.TrySetResult(true);
                return ValueTask.FromResult(
                    MqttZeroConnectionInterceptionResult.Continue);
            }
        }

        private sealed class ServerHardeningTokenConnectionObserver
            : IMqttZeroConnectionObserver
        {
            private readonly ServerHardeningCallbackRecorder _recorder;

            public ServerHardeningTokenConnectionObserver(
                ServerHardeningCallbackRecorder recorder)
            {
                _recorder = recorder;
            }

            public ValueTask OnConnectedAsync(
                MqttZeroBrokerClientConnectedContext context,
                CancellationToken cancellationToken)
            {
                _recorder.ConnectedTokenCanBeCanceled =
                    cancellationToken.CanBeCanceled;
                return ValueTask.CompletedTask;
            }

            public ValueTask OnDisconnectedAsync(
                MqttZeroBrokerClientDisconnectedContext context,
                CancellationToken cancellationToken)
            {
                _recorder.DisconnectedTokenCanBeCanceled =
                    cancellationToken.CanBeCanceled;
                _recorder.Disconnected.TrySetResult(true);
                return ValueTask.CompletedTask;
            }
        }

        private sealed class ServerHardeningBlockingDisconnectObserver
            : IMqttZeroConnectionObserver
        {
            private static TaskCompletionSource PendingRelease = CreateSignal();

            public static TaskCompletionSource DisconnectedStarted
            {
                get;
                private set;
            } = CreateSignal();

            public static void Reset()
            {
                PendingRelease = CreateSignal();
                DisconnectedStarted = CreateSignal();
            }

            public static void Release()
            {
                PendingRelease.TrySetResult();
            }

            public ValueTask OnConnectedAsync(
                MqttZeroBrokerClientConnectedContext context,
                CancellationToken cancellationToken)
            {
                return ValueTask.CompletedTask;
            }

            public async ValueTask OnDisconnectedAsync(
                MqttZeroBrokerClientDisconnectedContext context,
                CancellationToken cancellationToken)
            {
                DisconnectedStarted.TrySetResult();
                await PendingRelease.Task.WaitAsync(cancellationToken);
            }

            private static TaskCompletionSource CreateSignal()
            {
                return new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        private sealed class ServerHardeningConnectionObserver
            : IMqttZeroConnectionObserver
        {
            private readonly ServerHardeningConnectionRecorder _recorder;

            public ServerHardeningConnectionObserver(
                ServerHardeningConnectionRecorder recorder)
            {
                _recorder = recorder;
            }

            public ValueTask OnConnectedAsync(
                MqttZeroBrokerClientConnectedContext context,
                CancellationToken cancellationToken)
            {
                return ValueTask.CompletedTask;
            }

            public ValueTask OnDisconnectedAsync(
                MqttZeroBrokerClientDisconnectedContext context,
                CancellationToken cancellationToken)
            {
                _recorder.Disconnected.TrySetResult(context);
                return ValueTask.CompletedTask;
            }
        }

        private sealed class ServerHardeningPublishReasonInterceptor
            : IMqttZeroPublishInterceptor
        {
            public ValueTask<MqttZeroInterceptionResult> InterceptAsync(
                MqttZeroPublishContext context,
                CancellationToken cancellationToken)
            {
                context.ResultReasonCode = MqttReasonCode.NotAuthorized;
                context.ReasonString = "blocked";
                return ValueTask.FromResult(
                    MqttZeroInterceptionResult.Consume);
            }
        }

        private sealed class ServerHardeningPublishCloseInterceptor
            : IMqttZeroPublishInterceptor
        {
            public ValueTask<MqttZeroInterceptionResult> InterceptAsync(
                MqttZeroPublishContext context,
                CancellationToken cancellationToken)
            {
                context.ResultReasonCode = MqttReasonCode.NotAuthorized;
                context.ReasonString = "closed";
                return ValueTask.FromResult(
                    MqttZeroInterceptionResult.CloseConnection);
            }
        }

        private sealed class ServerHardeningSubscribeReasonInterceptor
            : IMqttZeroSubscribeInterceptor
        {
            public ValueTask<MqttZeroInterceptionResult> InterceptAsync(
                MqttZeroSubscribeContext context,
                CancellationToken cancellationToken)
            {
                string filter = System.Text.Encoding.UTF8.GetString(
                    context.TopicFilter.FirstSpan);
                if (filter.StartsWith("allowed/", StringComparison.Ordinal))
                {
                    return ValueTask.FromResult(
                        MqttZeroInterceptionResult.Continue);
                }

                context.ReasonString = filter.StartsWith(
                    "conflict-a/",
                    StringComparison.Ordinal)
                    ? "first"
                    : filter.StartsWith(
                        "conflict-b/",
                        StringComparison.Ordinal)
                        ? "second"
                        : "blocked";
                return ValueTask.FromResult(
                    MqttZeroInterceptionResult.Consume);
            }
        }

        private static MqttSubscriptionRequest CreateSubscription(
            string topicFilter)
        {
            return new MqttSubscriptionRequest
            {
                TopicFilter = new ReadOnlySequence<byte>(
                    System.Text.Encoding.UTF8.GetBytes(topicFilter))
            };
        }

        private static async Task<WebApplication>
            StartServerHardeningBrokerAsync(
                int port,
                Action<IMqttZeroBuilder> configure,
                Action<IServiceCollection>? configureServices = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(
                kestrel => kestrel.Listen(
                    IPAddress.Loopback,
                    port,
                    listen => listen.UseMqttZero()));
            IMqttZeroBuilder mqttZeroBuilder = builder.Services.AddMqttZero();
            configure(mqttZeroBuilder);
            configureServices?.Invoke(builder.Services);
            WebApplication app = builder.Build();
            await app.StartAsync(TestContext.Current.CancellationToken);
            return app;
        }

        private static async Task<MqttPacket?> ReadPacketOrEndAsync(
            NetworkStream stream,
            CancellationToken cancellationToken)
        {
            byte[] buffer = new byte[65536];
            int count = await stream.ReadAsync(
                buffer.AsMemory(0, 1),
                cancellationToken);
            if (count == 0)
            {
                return null;
            }

            while (count < buffer.Length)
            {
                if (MqttPacketCodec.TryDecode(
                        new ReadOnlySequence<byte>(buffer, 0, count),
                        MqttProtocolVersion.V500,
                        out MqttPacket? packet,
                        out _))
                {
                    return packet ??
                        throw new InvalidOperationException(
                            "Decoded packet was null.");
                }

                int read = await stream.ReadAsync(
                    buffer.AsMemory(count, 1),
                    cancellationToken);
                if (read == 0)
                {
                    throw new EndOfStreamException();
                }

                count += read;
            }

            throw new InvalidOperationException(
                "MQTT packet exceeded the test buffer.");
        }
    }
}
