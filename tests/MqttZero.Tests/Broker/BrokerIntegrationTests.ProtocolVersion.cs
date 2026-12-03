using MqttZero.Protocol;
using MqttZero.Server.Broker;
using MqttZero.Server.Sessions;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using MQTTnet;
using MQTTnet.Protocol;
using MqttQualityOfServiceLevel =
    MQTTnet.Protocol.MqttQualityOfServiceLevel;
using System.Linq;

namespace MqttZero.Tests.Broker
{
    public sealed partial class BrokerIntegrationTests
    {
        private static MQTTnet.MqttClientOptions CreateV311ClientOptions(
            int port,
            string clientId,
            bool cleanSession = true)
        {
            return new MqttClientOptionsBuilder()
                .WithTcpServer("127.0.0.1", port)
                .WithProtocolVersion(
                    MQTTnet.Formatter.MqttProtocolVersion.V311)
                .WithClientId(clientId)
                .WithCleanSession(cleanSession)
                .Build();
        }

        [Fact(Timeout = 30_000)]
        public async Task RoutesMessagesBetweenV311Clients()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttClientFactory factory = new();
            using IMqttClient subscriber = factory.CreateMqttClient();
            using IMqttClient publisher = factory.CreateMqttClient();
            TaskCompletionSource<string> received = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            subscriber.ApplicationMessageReceivedAsync += eventArgs =>
            {
                received.TrySetResult(
                    eventArgs.ApplicationMessage.ConvertPayloadToString());
                return Task.CompletedTask;
            };

            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            await subscriber.ConnectAsync(
                CreateV311ClientOptions(port, "v311-subscriber"),
                cancellationToken);
            await publisher.ConnectAsync(
                CreateV311ClientOptions(port, "v311-publisher"),
                cancellationToken);
            await subscriber.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(
                        "v311/data",
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);
            await publisher.PublishAsync(
                new MqttApplicationMessageBuilder()
                    .WithTopic("v311/data")
                    .WithPayload("hello")
                    .WithQualityOfServiceLevel(
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);

            Assert.Equal(
                "hello",
                await received.Task.WaitAsync(
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
        }

        [Fact(Timeout = 30_000)]
        public async Task SupportsQosTwoBetweenV311Clients()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttClientFactory factory = new();
            using IMqttClient subscriber = factory.CreateMqttClient();
            using IMqttClient publisher = factory.CreateMqttClient();
            List<string> received = [];
            subscriber.ApplicationMessageReceivedAsync += eventArgs =>
            {
                lock (received)
                {
                    received.Add(
                        eventArgs.ApplicationMessage.ConvertPayloadToString());
                }

                return Task.CompletedTask;
            };

            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            await subscriber.ConnectAsync(
                CreateV311ClientOptions(port, "v311-qos2-subscriber"),
                cancellationToken);
            await publisher.ConnectAsync(
                CreateV311ClientOptions(port, "v311-qos2-publisher"),
                cancellationToken);
            await subscriber.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(
                        "v311/qos2",
                        MqttQualityOfServiceLevel.ExactlyOnce)
                    .Build(),
                cancellationToken);
            await publisher.PublishAsync(
                new MqttApplicationMessageBuilder()
                    .WithTopic("v311/qos2")
                    .WithPayload("exactly-once")
                    .WithQualityOfServiceLevel(
                        MqttQualityOfServiceLevel.ExactlyOnce)
                    .Build(),
                cancellationToken);

            DateTimeOffset deadline =
                DateTimeOffset.UtcNow.AddSeconds(5);
            while (DateTimeOffset.UtcNow < deadline)
            {
                lock (received)
                {
                    if (received.Count > 0)
                    {
                        break;
                    }
                }

                await Task.Delay(20, cancellationToken);
            }

            lock (received)
            {
                Assert.Equal("exactly-once", Assert.Single(received));
            }
        }

        [Fact(Timeout = 30_000)]
        public async Task ResumesV311SessionWithoutCleanSession()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttClientFactory factory = new();
            using IMqttClient subscriber = factory.CreateMqttClient();
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            MQTTnet.MqttClientConnectResult first = await subscriber.ConnectAsync(
                CreateV311ClientOptions(
                    port,
                    "v311-persistent",
                    cleanSession: false),
                cancellationToken);
            Assert.False(first.IsSessionPresent);
            await subscriber.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(
                        "v311/offline",
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);
            await subscriber.DisconnectAsync(cancellationToken: cancellationToken);

            using IMqttClient publisher = factory.CreateMqttClient();
            await publisher.ConnectAsync(
                CreateV311ClientOptions(port, "v311-offline-publisher"),
                cancellationToken);
            await publisher.PublishAsync(
                new MqttApplicationMessageBuilder()
                    .WithTopic("v311/offline")
                    .WithPayload("queued")
                    .WithQualityOfServiceLevel(
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);

            TaskCompletionSource<string> received = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            subscriber.ApplicationMessageReceivedAsync += eventArgs =>
            {
                received.TrySetResult(
                    eventArgs.ApplicationMessage.ConvertPayloadToString());
                return Task.CompletedTask;
            };
            MQTTnet.MqttClientConnectResult resumed =
                await subscriber.ConnectAsync(
                    CreateV311ClientOptions(
                        port,
                        "v311-persistent",
                        cleanSession: false),
                    cancellationToken);

            Assert.True(resumed.IsSessionPresent);
            Assert.Equal(
                "queued",
                await received.Task.WaitAsync(
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
        }

        [Fact(Timeout = 30_000)]
        public async Task V311SubscriberReceivesV5PublishWithoutProperties()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttClientFactory factory = new();
            using IMqttClient subscriber = factory.CreateMqttClient();
            using IMqttClient publisher = factory.CreateMqttClient();
            TaskCompletionSource<string> received = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            subscriber.ApplicationMessageReceivedAsync += eventArgs =>
            {
                received.TrySetResult(
                    eventArgs.ApplicationMessage.ConvertPayloadToString());
                return Task.CompletedTask;
            };

            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            await subscriber.ConnectAsync(
                CreateV311ClientOptions(port, "v311-property-subscriber"),
                cancellationToken);
            await publisher.ConnectAsync(
                CreateClientOptions(port, "v5-property-publisher"),
                cancellationToken);
            await subscriber.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(
                        "v311/properties",
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);
            await publisher.PublishAsync(
                new MqttApplicationMessageBuilder()
                    .WithTopic("v311/properties")
                    .WithPayload("payload")
                    .WithQualityOfServiceLevel(
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .WithMessageExpiryInterval(30)
                    .Build(),
                cancellationToken);

            Assert.Equal(
                "payload",
                await received.Task.WaitAsync(
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
        }

        [Fact(Timeout = 30_000)]
        public async Task V311TakeoverAdoptsInfiniteSessionExpiry()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttZeroBroker broker =
                app.Services.GetRequiredService<MqttZeroBroker>();
            MqttClientFactory factory = new();
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            using (IMqttClient v5 = factory.CreateMqttClient())
            {
                await v5.ConnectAsync(
                    CreatePersistentClientOptions(port, "mixed-version"),
                    cancellationToken);
                await v5.SubscribeAsync(
                    new MqttClientSubscribeOptionsBuilder()
                        .WithTopicFilter(
                            "mixed/data",
                            MqttQualityOfServiceLevel.AtLeastOnce)
                        .Build(),
                    cancellationToken);
            }

            using IMqttClient v3 = factory.CreateMqttClient();
            MQTTnet.MqttClientConnectResult resumed = await v3.ConnectAsync(
                CreateV311ClientOptions(
                    port,
                    "mixed-version",
                    cleanSession: false),
                cancellationToken);

            Assert.True(resumed.IsSessionPresent);
            MqttZeroSessionSnapshot snapshot = Assert.Single(
                broker.GetSessionSnapshots(),
                session => session.ClientId == "mixed-version");
            Assert.Equal(uint.MaxValue, snapshot.ExpiryIntervalSeconds);
        }

        [Fact(Timeout = 30_000)]
        public async Task V5TakeoverAdoptsNewSessionExpiry()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttZeroBroker broker =
                app.Services.GetRequiredService<MqttZeroBroker>();
            MqttClientFactory factory = new();
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            using (IMqttClient v3 = factory.CreateMqttClient())
            {
                await v3.ConnectAsync(
                    CreateV311ClientOptions(
                        port,
                        "mixed-version-v5",
                        cleanSession: false),
                    cancellationToken);
            }

            using IMqttClient v5 = factory.CreateMqttClient();
            await v5.ConnectAsync(
                new MqttClientOptionsBuilder()
                    .WithTcpServer("127.0.0.1", port)
                    .WithProtocolVersion(
                        MQTTnet.Formatter.MqttProtocolVersion.V500)
                    .WithClientId("mixed-version-v5")
                    .WithCleanStart(false)
                    .WithSessionExpiryInterval(0)
                    .Build(),
                cancellationToken);

            MqttZeroSessionSnapshot snapshot = Assert.Single(
                broker.GetSessionSnapshots(),
                session => session.ClientId == "mixed-version-v5");
            Assert.Equal(0U, snapshot.ExpiryIntervalSeconds);
        }

        [Fact(Timeout = 30_000)]
        public async Task V311SharedSubscriptionDistributesMessages()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttClientFactory factory = new();
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            int first = 0;
            int second = 0;
            using IMqttClient subscriberA = factory.CreateMqttClient();
            using IMqttClient subscriberB = factory.CreateMqttClient();
            subscriberA.ApplicationMessageReceivedAsync += _ =>
            {
                Interlocked.Increment(ref first);
                return Task.CompletedTask;
            };
            subscriberB.ApplicationMessageReceivedAsync += _ =>
            {
                Interlocked.Increment(ref second);
                return Task.CompletedTask;
            };
            await subscriberA.ConnectAsync(
                CreateV311ClientOptions(port, "v311-share-a"),
                cancellationToken);
            await subscriberB.ConnectAsync(
                CreateV311ClientOptions(port, "v311-share-b"),
                cancellationToken);
            MqttClientSubscribeOptions sharedSubscribe =
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(
                        "$share/group/v311/shared",
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build();
            await subscriberA.SubscribeAsync(
                sharedSubscribe,
                cancellationToken);
            await subscriberB.SubscribeAsync(
                sharedSubscribe,
                cancellationToken);

            using IMqttClient publisher = factory.CreateMqttClient();
            await publisher.ConnectAsync(
                CreateV311ClientOptions(port, "v311-share-publisher"),
                cancellationToken);
            for (int index = 0; index < 6; index++)
            {
                await publisher.PublishAsync(
                    new MqttApplicationMessageBuilder()
                        .WithTopic("v311/shared")
                        .WithPayload(index.ToString(
                            System.Globalization.CultureInfo.InvariantCulture))
                        .WithQualityOfServiceLevel(
                            MqttQualityOfServiceLevel.AtLeastOnce)
                        .Build(),
                    cancellationToken);
            }

            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(5);
            while (DateTimeOffset.UtcNow < deadline &&
                Volatile.Read(ref first) + Volatile.Read(ref second) < 6)
            {
                await Task.Delay(20, cancellationToken);
            }

            Assert.Equal(6, Volatile.Read(ref first) + Volatile.Read(ref second));
            Assert.True(Volatile.Read(ref first) > 0);
            Assert.True(Volatile.Read(ref second) > 0);
        }

        [Fact(Timeout = 30_000)]
        public async Task SharedSubscriptionDoesNotReceiveRetainedMessages()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(port);
            MqttClientFactory factory = new();
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            using IMqttClient publisher = factory.CreateMqttClient();
            await publisher.ConnectAsync(
                CreateV311ClientOptions(port, "retained-publisher"),
                cancellationToken);
            await publisher.PublishAsync(
                new MqttApplicationMessageBuilder()
                    .WithTopic("shared/retained")
                    .WithPayload("retained-value")
                    .WithRetainFlag()
                    .WithQualityOfServiceLevel(
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);

            int received = 0;
            using IMqttClient v311 = factory.CreateMqttClient();
            using IMqttClient v5 = factory.CreateMqttClient();
            v311.ApplicationMessageReceivedAsync += _ =>
            {
                Interlocked.Increment(ref received);
                return Task.CompletedTask;
            };
            v5.ApplicationMessageReceivedAsync += _ =>
            {
                Interlocked.Increment(ref received);
                return Task.CompletedTask;
            };
            await v311.ConnectAsync(
                CreateV311ClientOptions(port, "retained-v311"),
                cancellationToken);
            await v5.ConnectAsync(
                CreateClientOptions(port, "retained-v5"),
                cancellationToken);
            await v311.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(
                        "$share/group/shared/retained",
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);
            await v5.SubscribeAsync(
                new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(
                        "$share/group/shared/retained",
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);

            await Task.Delay(600, cancellationToken);

            Assert.Equal(0, Volatile.Read(ref received));
        }
    }
}
