using Microsoft.Extensions.DependencyInjection;
using MqttZero.Server;
using MqttZero.AspNetCore;
using MqttZero.Protocol;
using MqttZero.Server.Sessions;
using MqttZero.Server.Storage;
using MqttZero.Tests.Support;
using MqttZero.Memory;
using System.Buffers;
using System.Reflection;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Storage
{
    public sealed class PersistenceStoreTests
    {
        [Fact]
        public async Task BrokerRestoresSessionsFromCustomStore()
        {
            TestSessionStore sessionStore = new();
            sessionStore.Sessions["restored"] = new MqttZeroPersistedSession
            {
                ClientId = "restored",
                ExpiryInterval = 60,
                Subscriptions =
                [
                    new MqttZeroPersistedSubscription
                    {
                        TopicFilter = "restored/#"u8.ToArray(),
                        QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
                    }
                ]
            };
            ServiceCollection services = new();
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
            services.AddSingleton<IMqttZeroMessageStore, TestMessageStore>();
            services.AddSingleton<IMqttZeroRetainedMessageStore, TestRetainedStore>();
            services.AddMqttZero();
            await using ServiceProvider provider = services.BuildServiceProvider();
            MqttZeroBroker broker = CreateIsolatedBroker(provider);

            await broker.StartAsync(TestContext.Current.CancellationToken);

            MqttZeroSessionSnapshot session = Assert.Single(broker.GetSessionSnapshots());
            Assert.Equal("restored", session.ClientId);
            Assert.Equal(1, session.SubscriptionCount);
        }

        [Fact]
        public async Task SaveAsyncRoundTripsEveryPersistedMessageKind()
        {
            TestMessageStore store = new();
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            MqttZeroPersistedMessage[] messages =
            [
                CreateKindMessage(
                    1,
                    MqttZeroPersistedMessageKind.Queued,
                    MqttZeroPersistedDeliveryState.AwaitPubAck),
                CreateKindMessage(
                    2,
                    MqttZeroPersistedMessageKind.Outbound,
                    MqttZeroPersistedDeliveryState.AwaitPubRec),
                CreateKindMessage(
                    3,
                    MqttZeroPersistedMessageKind.InboundQos2,
                    MqttZeroPersistedDeliveryState.Queued),
                CreateKindMessage(
                    4,
                    MqttZeroPersistedMessageKind.InboundDispatch,
                    MqttZeroPersistedDeliveryState.Queued)
            ];

            foreach (MqttZeroPersistedMessage message in messages)
            {
                await store.SaveAsync(message, cancellationToken);
            }

            IReadOnlyList<MqttZeroPersistedMessage> loaded =
                await store.LoadAllAsync(cancellationToken);
            Assert.Equal(messages.Length, loaded.Count);
            foreach (MqttZeroPersistedMessage expected in messages)
            {
                MqttZeroPersistedMessage actual = Assert.Single(
                    loaded,
                    message => message.MessageId == expected.MessageId);
                Assert.Equal(expected.Kind, actual.Kind);
                Assert.Equal(expected.State, actual.State);
                Assert.Equal(
                    expected.PacketIdentifier,
                    actual.PacketIdentifier);
            }
        }

        [Fact]
        public async Task RestoreEnforcesLimitsAndReturnsSkippedLeasesToPool()
        {
            TestSessionStore sessionStore = new();
            sessionStore.Sessions["limited"] = new MqttZeroPersistedSession
            {
                ClientId = "limited",
                ExpiryInterval = 60
            };
            TestMessageStore messageStore = new();
            messageStore.Messages.Add(CreateMessage(1, 1));
            messageStore.Messages.Add(CreateMessage(2, 2));
            TestRetainedStore retainedStore = new();
            retainedStore.Messages["retained/one"] = new MqttZeroPersistedRetainedMessage
            {
                Topic = "retained/one"u8.ToArray(),
                Payload = new byte[256]
            };
            retainedStore.Messages["retained/two"] = new MqttZeroPersistedRetainedMessage
            {
                Topic = "retained/two"u8.ToArray(),
                Payload = new byte[256]
            };
            ServiceCollection services = new();
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
            services.AddSingleton<IMqttZeroMessageStore>(messageStore);
            services.AddSingleton<IMqttZeroRetainedMessageStore>(retainedStore);
            services.AddMqttZero(options =>
            {
                options.MaxInflight = 1;
                options.MaxMessageQueueLength = 1;
                options.MaxRetainedMessages = 1;
            });
            await using ServiceProvider provider = services.BuildServiceProvider();
            MqttZeroBroker broker = CreateIsolatedBroker(provider);
            MqttZeroMemoryPool bufferPool = GetBufferPool(broker);

            await broker.StartAsync(TestContext.Current.CancellationToken);

            MqttZeroSessionSnapshot session = Assert.Single(broker.GetSessionSnapshots());
            Assert.Equal(1, session.InflightMessageCount);
            Assert.Single(broker.GetRetainedMessageSnapshots());
            Assert.Single(messageStore.DeletedMessageIds);
            Assert.True(bufferPool.RentedBytes > 0);

            await broker.DisposeAsync();
            Assert.Equal(0, bufferPool.RentedBytes);
        }

        [Fact]
        public async Task RestoreLimitsInboundQos2ByMaxAwaitingPubRel()
        {
            TestSessionStore sessionStore = new();
            sessionStore.Sessions["awaiting"] = new MqttZeroPersistedSession
            {
                ClientId = "awaiting",
                ExpiryInterval = 60
            };
            TestMessageStore messageStore = new();
            messageStore.Messages.Add(CreateInboundMessage(1));
            messageStore.Messages.Add(CreateInboundMessage(2));
            ServiceCollection services = new();
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
            services.AddSingleton<IMqttZeroMessageStore>(messageStore);
            services.AddSingleton<IMqttZeroRetainedMessageStore, TestRetainedStore>();
            services.AddMqttZero(options =>
            {
                options.MaxInflight = 100;
                options.MaxAwaitingPubRel = 1;
            });
            await using ServiceProvider provider = services.BuildServiceProvider();
            MqttZeroBroker broker = CreateIsolatedBroker(provider);

            await broker.StartAsync(TestContext.Current.CancellationToken);

            MqttZeroSessionSnapshot session = Assert.Single(broker.GetSessionSnapshots());
            Assert.Equal(1, session.InboundQos2MessageCount);
            Assert.Single(
                messageStore.Messages,
                message => message.Kind == MqttZeroPersistedMessageKind.InboundQos2);
        }

        [Fact]
        public async Task RestoreTreatsZeroRetainedCountAsUnlimited()
        {
            TestRetainedStore retainedStore = new();
            retainedStore.Messages["retained/one"] = new MqttZeroPersistedRetainedMessage
            {
                Topic = "retained/one"u8.ToArray(),
                Payload = "one"u8.ToArray()
            };
            retainedStore.Messages["retained/two"] = new MqttZeroPersistedRetainedMessage
            {
                Topic = "retained/two"u8.ToArray(),
                Payload = "two"u8.ToArray()
            };
            ServiceCollection services = new();
            services.AddSingleton<IMqttZeroSessionStore, TestSessionStore>();
            services.AddSingleton<IMqttZeroMessageStore, TestMessageStore>();
            services.AddSingleton<IMqttZeroRetainedMessageStore>(retainedStore);
            services.AddMqttZero(options => options.MaxRetainedMessages = 0);
            await using ServiceProvider provider = services.BuildServiceProvider();
            MqttZeroBroker broker = CreateIsolatedBroker(provider);

            await broker.StartAsync(TestContext.Current.CancellationToken);

            Assert.Equal(2, broker.GetRetainedMessageSnapshots().Count);
        }

        [Fact]
        public async Task RestoreFailureLeavesBrokerEmptyAndReleasesStagedLeases()
        {
            TestSessionStore sessionStore = new();
            sessionStore.Sessions["broken"] = new MqttZeroPersistedSession
            {
                ClientId = "broken",
                ExpiryInterval = 60
            };
            TestMessageStore messageStore = new()
            {
                LoadException = new InvalidOperationException("load failed")
            };
            ServiceCollection services = new();
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
            services.AddSingleton<IMqttZeroMessageStore>(messageStore);
            services.AddSingleton<IMqttZeroRetainedMessageStore, TestRetainedStore>();
            services.AddMqttZero();
            await using ServiceProvider provider = services.BuildServiceProvider();
            MqttZeroBroker broker = CreateIsolatedBroker(provider);
            MqttZeroMemoryPool bufferPool = GetBufferPool(broker);

            await Assert.ThrowsAsync<InvalidOperationException>(
                async () => await broker.StartAsync(
                    TestContext.Current.CancellationToken));

            Assert.Empty(broker.GetSessionSnapshots());
            Assert.Empty(broker.GetRetainedMessageSnapshots());
            Assert.Equal(0, bufferPool.RentedBytes);
        }

        [Fact]
        public async Task RetainedStoreFailureAndCapacityLimitsLeaveMemoryUnchanged()
        {
            TestRetainedStore retainedStore = new()
            {
                FailNextSave = true
            };
            ServiceCollection services = new();
            services.AddSingleton<IMqttZeroSessionStore, TestSessionStore>();
            services.AddSingleton<IMqttZeroMessageStore, TestMessageStore>();
            services.AddSingleton<IMqttZeroRetainedMessageStore>(retainedStore);
            services.AddMqttZero(options => options.MaxRetainedBytes = 20);
            await using ServiceProvider provider = services.BuildServiceProvider();
            MqttZeroBroker broker = CreateIsolatedBroker(provider);
            await broker.StartAsync(TestContext.Current.CancellationToken);

            await Assert.ThrowsAsync<InvalidOperationException>(
                async () => await broker.PublishAsync(
                    "retained/a",
                    new ReadOnlySequence<byte>(new byte[4]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    true,
                    TestContext.Current.CancellationToken));
            Assert.Empty(broker.GetRetainedMessageSnapshots());
            Assert.Empty(retainedStore.Messages);

            await broker.PublishAsync(
                "retained/a",
                new ReadOnlySequence<byte>(new byte[4]),
                MqttQualityOfServiceLevel.AtMostOnce,
                true,
                TestContext.Current.CancellationToken);
            Assert.Single(broker.GetRetainedMessageSnapshots());
            Assert.Single(retainedStore.Messages);

            await Assert.ThrowsAsync<InvalidOperationException>(
                async () => await broker.PublishAsync(
                    "retained/b",
                    new ReadOnlySequence<byte>(new byte[4]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    true,
                    TestContext.Current.CancellationToken));
            Assert.Single(broker.GetRetainedMessageSnapshots());
            Assert.Single(retainedStore.Messages);
            await broker.DisposeAsync();
        }

        [Fact]
        public async Task RetainedCapacityIncludesPropertiesBeforeSaving()
        {
            TestRetainedStore retainedStore = new();
            ServiceCollection services = new();
            services.AddSingleton<IMqttZeroSessionStore, TestSessionStore>();
            services.AddSingleton<IMqttZeroMessageStore, TestMessageStore>();
            services.AddSingleton<IMqttZeroRetainedMessageStore>(retainedStore);
            services.AddMqttZero(options => options.MaxRetainedBytes = 2);
            await using ServiceProvider provider = services.BuildServiceProvider();
            MqttZeroBroker broker = CreateIsolatedBroker(provider);
            await broker.StartAsync(TestContext.Current.CancellationToken);

            await Assert.ThrowsAsync<InvalidOperationException>(
                async () => await broker.PublishAsync(
                    new MqttZeroPublishMessage
                    {
                        Topic = "a",
                        Payload = new ReadOnlySequence<byte>("b"u8.ToArray()),
                        Retain = true,
                        Properties = new MqttPublishProperties
                        {
                            ContentType = "x"
                        }
                    },
                    TestContext.Current.CancellationToken));

            Assert.Empty(broker.GetRetainedMessageSnapshots());
            Assert.Empty(retainedStore.Messages);
        }

        private static MqttZeroPersistedMessage CreateMessage(
            long messageId,
            ushort packetIdentifier)
        {
            return new MqttZeroPersistedMessage
            {
                ClientId = "limited",
                MessageId = messageId,
                PacketIdentifier = packetIdentifier,
                Kind = MqttZeroPersistedMessageKind.Outbound,
                State = MqttZeroPersistedDeliveryState.AwaitPubAck,
                Topic = "limited/topic"u8.ToArray(),
                Payload = new byte[256],
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
            };
        }

        private static MqttZeroPersistedMessage CreateKindMessage(
            long messageId,
            MqttZeroPersistedMessageKind kind,
            MqttZeroPersistedDeliveryState state)
        {
            return new MqttZeroPersistedMessage
            {
                ClientId = "round-trip",
                MessageId = messageId,
                PacketIdentifier = (ushort)messageId,
                Kind = kind,
                State = state,
                Topic = "round-trip/topic"u8.ToArray(),
                Payload = new byte[64],
                QualityOfServiceLevel = MqttQualityOfServiceLevel.AtLeastOnce
            };
        }

        private static MqttZeroPersistedMessage CreateInboundMessage(
            ushort packetIdentifier)
        {
            return new MqttZeroPersistedMessage
            {
                ClientId = "awaiting",
                MessageId = packetIdentifier,
                PacketIdentifier = packetIdentifier,
                Kind = MqttZeroPersistedMessageKind.InboundQos2,
                State = MqttZeroPersistedDeliveryState.Queued,
                Topic = "awaiting/topic"u8.ToArray(),
                Payload = "value"u8.ToArray(),
                QualityOfServiceLevel = MqttQualityOfServiceLevel.ExactlyOnce
            };
        }

        private static MqttZeroMemoryPool GetBufferPool(MqttZeroBroker broker)
        {
            FieldInfo field = typeof(MqttZeroBroker).GetField(
                "_bufferPool",
                BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (MqttZeroMemoryPool)field.GetValue(broker)!;
        }

        private sealed class TestSessionStore : IMqttZeroSessionStore
        {
            public bool IsEnabled
            {
                get
                {
                    return true;
                }
            }

            public Dictionary<string, MqttZeroPersistedSession> Sessions { get; } = [];

            public ValueTask<IReadOnlyList<MqttZeroPersistedSession>> LoadAllAsync(
                CancellationToken cancellationToken)
            {
                return ValueTask.FromResult<IReadOnlyList<MqttZeroPersistedSession>>(
                    Sessions.Values.ToArray());
            }

            public ValueTask SaveAsync(
                MqttZeroPersistedSession session,
                CancellationToken cancellationToken)
            {
                Sessions[session.ClientId] = session;
                return ValueTask.CompletedTask;
            }

            public ValueTask DeleteAsync(string clientId, CancellationToken cancellationToken)
            {
                Sessions.Remove(clientId);
                return ValueTask.CompletedTask;
            }
        }

        private sealed class TestMessageStore : InMemoryMessageStore
        {
        }

        private sealed class TestRetainedStore : IMqttZeroRetainedMessageStore
        {
            private int _failNextSave;

            public Dictionary<string, MqttZeroPersistedRetainedMessage> Messages { get; } = [];

            public bool FailNextSave
            {
                get
                {
                    return Volatile.Read(ref _failNextSave) != 0;
                }
                set
                {
                    Volatile.Write(ref _failNextSave, value ? 1 : 0);
                }
            }

            public bool IsEnabled
            {
                get
                {
                    return true;
                }
            }

            public ValueTask<IReadOnlyList<MqttZeroPersistedRetainedMessage>> LoadAllAsync(
                CancellationToken cancellationToken)
            {
                return ValueTask.FromResult<IReadOnlyList<MqttZeroPersistedRetainedMessage>>(
                    Messages.Values.ToArray());
            }

            public ValueTask SaveAsync(MqttZeroPersistedRetainedMessage message, CancellationToken cancellationToken)
            {
                if (Interlocked.Exchange(ref _failNextSave, 0) != 0)
                {
                    throw new InvalidOperationException("Retained save failed.");
                }

                Messages[System.Text.Encoding.UTF8.GetString(message.Topic.Span)] = message;
                return ValueTask.CompletedTask;
            }

            public ValueTask DeleteAsync(string topic, CancellationToken cancellationToken)
            {
                Messages.Remove(topic);
                return ValueTask.CompletedTask;
            }

        }

        private static MqttZeroBroker CreateIsolatedBroker(
            ServiceProvider provider)
        {
            MqttZeroBroker broker =
                provider.GetRequiredService<MqttZeroBroker>();
            broker.UseMemoryPool(
                new MqttZero.Memory.MqttZeroMemoryPool(
                    MqttZero.Memory.MqttZeroMemoryPoolLayout.Default));
            return broker;
        }
    }
}
