using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server;
using MqttZero.Server.Clients;
using MqttZero.Server.Egress;
using MqttZero.Server.Interceptors;
using MqttZero.Server.Routing;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using MqttZero.Server.Storage;
using MqttZero.Tests.Support;
using System.Diagnostics;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Reflection;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Broker
{
    public sealed class OutboundDeliveryTests
    {
        [Fact(Timeout = 5_000)]
        public async Task QosOnePublisherIsAcknowledgedBeforeSubscriberFlushCompletes()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 100
            };
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            BlockingPipeWriter subscriberWriter = new();
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new("receiver", options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "large/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>("large/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[64 * 1024]),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                null,
                null);
            lease.PacketIdentifier = 7;

            try
            {
                ValueTask route = broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    lease,
                    cancellationToken: TestContext.Current.CancellationToken);
                await subscriberWriter.FlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);

                // The publisher ack is posted on the publisher's shard while the
                // subscriber's egress is already blocked in FlushAsync on another
                // shard. Wait for the ack with a bound instead of sampling the
                // ValueTask at the exact instant the flush starts; the flush stays
                // blocked until the finally block, so an ack that waited for it
                // would still time out here.
                await route
                    .AsTask()
                    .WaitAsync(
                        TimeSpan.FromSeconds(2),
                        TestContext.Current.CancellationToken);
                Assert.True(route.IsCompletedSuccessfully);
                Assert.True(MqttPacketCodec.TryDecode(
                    publisherWriter.WrittenSequence, MqttProtocolVersion.V500,
                    out MqttPacket? packet,
                    out _));
                MqttPubAckPacket pubAck = Assert.IsType<MqttPubAckPacket>(packet);
                Assert.Equal((ushort)7, pubAck.PacketIdentifier);
            }
            finally
            {
                subscriberWriter.ReleaseFlush();
                await pump.StopAsync();
                lease.Release();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task DiagnosticsTrackPendingArrivalAndSignalDepths()
        {
            bool hadSwitch = AppContext.TryGetSwitch(
                MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                out bool originalSwitch);
            AppContext.SetSwitch(
                MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                true);
            try
            {
                MqttZeroOptions options = new()
                {
                    MaxMessageQueueLength = 10
                };
                await using MqttZeroBroker broker = MqttZeroBroker.Create(
                    options,
                    TimeProvider.System);
                await broker.StartAsync(
                    TestContext.Current.CancellationToken);
                BlockingPipeWriter subscriberWriter = new();
                await using MqttZeroBrokerClientConnection subscriberConnection =
                    new(
                        subscriberWriter,
                        new IPEndPoint(IPAddress.Loopback, 0),
                        MqttZeroTransportKind.Tcp,
                        0,
                        32,
                        1024 * 1024,
                        TimeProvider.System, MqttProtocolVersion.V500);
                MqttZeroSessionState receiver = new(
                    "receiver",
                    options.MaxMessageQueueLength);
                receiver.Subscriptions.Add(new MqttZeroSubscription(
                    "large/#"u8.ToArray(),
                    MqttQualityOfServiceLevel.AtLeastOnce,
                    false,
                    false,
                    null));
                receiver.Connection = subscriberConnection;
                AddSession(broker, receiver);
                RebuildRoutes(broker);
                using CancellationTokenSource pumpLifetime = new();
                MqttZeroSessionEgress pump = broker.StartEgress(
                    receiver,
                    subscriberConnection,
                    pumpLifetime.Token);
                await using MqttZeroBrokerClientConnection publisherConnection =
                    new(
                        new TrackingPipeWriter(),
                        new IPEndPoint(IPAddress.Loopback, 0),
                        MqttZeroTransportKind.Tcp,
                        0,
                        32,
                        1024 * 1024,
                        TimeProvider.System, MqttProtocolVersion.V500);
                MqttZeroSessionState publisher = new("publisher");
                MqttZeroMessageLease first = CreateQosOneLease(11);
                MqttZeroMessageLease second = CreateQosOneLease(12);
                broker.ResetFanoutDiagnosticsForTest();

                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        first,
                        cancellationToken: TestContext.Current.CancellationToken);
                    await subscriberWriter.FlushStarted.WaitAsync(
                        TimeSpan.FromSeconds(2),
                        TestContext.Current.CancellationToken);
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        second,
                        cancellationToken: TestContext.Current.CancellationToken);

                    // 第二条入队可能晚于路由调用返回（egress 仍在处理第一条），
                    // 等计数稳定后再取快照，避免负载高时读到只含第一条的中间状态。
                    long deadline = Stopwatch.GetTimestamp() +
                        (long)(Stopwatch.Frequency * 2.0);
                    MqttZeroFanoutDiagnosticsSnapshot snapshot =
                        broker.GetFanoutDiagnosticsForTest();
                    while (snapshot.PendingQueueDepthAtEnqueueCount < 2 &&
                        Stopwatch.GetTimestamp() < deadline)
                    {
                        await Task.Delay(
                            TimeSpan.FromMilliseconds(5),
                            TestContext.Current.CancellationToken);
                        snapshot = broker.GetFanoutDiagnosticsForTest();
                    }

                    Assert.Equal(
                        2,
                        snapshot.PendingQueueDepthAtEnqueueCount);
                    Assert.True(
                        snapshot.PendingQueueDepthAtEnqueueP50 >= 1);
                    Assert.True(
                        snapshot.PendingQueueDepthAtSignalCount >= 1);
                    Assert.Equal(1, snapshot.PendingArrivalGapCount);
                    Assert.True(
                        snapshot.PendingArrivalGapP50Microseconds >= 0);
                }
                finally
                {
                    subscriberWriter.ReleaseFlush();
                    await pump.StopAsync();
                    first.Release();
                    second.Release();
                }
            }
            finally
            {
                AppContext.SetSwitch(
                    MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                    hadSwitch && originalSwitch);
            }
        }

        [Fact(Timeout = 30_000)]
        public async Task BrokerStopCancelsSubscriberFlushBlockedPump()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 100
            };
            MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            BlockingPipeWriter subscriberWriter = new();
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new("receiver", options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "large/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>("large/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[64 * 1024]),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                null,
                null);
            lease.PacketIdentifier = 7;
            Task stop = Task.CompletedTask;

            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    lease,
                    cancellationToken: TestContext.Current.CancellationToken);
                await subscriberWriter.FlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);

                stop = broker.StopAsync(
                    TestContext.Current.CancellationToken).AsTask();
                await stop.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
            }
            finally
            {
                subscriberWriter.ReleaseFlush();
                if (!stop.IsCompleted)
                {
                    try
                    {
                        await stop.WaitAsync(
                            TimeSpan.FromSeconds(2),
                            CancellationToken.None);
                    }
                    catch (Exception)
                    {
                    }
                }

                await pump.StopAsync();
                lease.Release();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
                await broker.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task QosZeroPublisherContinuesWhileSubscriberFlushIsBlocked()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 100
            };
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            BlockingPipeWriter subscriberWriter = new();
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "large/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease first = CreateQosZeroLease();
            MqttZeroMessageLease second = CreateQosZeroLease();

            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    first,
                    cancellationToken: TestContext.Current.CancellationToken);
                await subscriberWriter.FlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);

                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    second,
                    cancellationToken: TestContext.Current.CancellationToken).AsTask().WaitAsync(
                        TimeSpan.FromSeconds(1),
                        TestContext.Current.CancellationToken);
            }
            finally
            {
                subscriberWriter.ReleaseFlush();
                await pump.StopAsync();
                first.Release();
                second.Release();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task UnknownQosOnePubAckWithoutPendingRecordsEmptySignal()
        {
            bool hadSwitch = AppContext.TryGetSwitch(
                MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                out bool originalSwitch);
            AppContext.SetSwitch(
                MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                true);
            try
            {
                await using MqttZeroBroker broker = MqttZeroBroker.Create(
                    new MqttZeroOptions(),
                    TimeProvider.System);
                await broker.StartAsync(
                    TestContext.Current.CancellationToken);
                TrackingPipeWriter subscriberWriter = new();
                await using MqttZeroBrokerClientConnection subscriberConnection = new(
                    subscriberWriter,
                    new IPEndPoint(IPAddress.Loopback, 0),
                    MqttZeroTransportKind.Tcp,
                    0,
                    32,
                    1024 * 1024,
                    TimeProvider.System, MqttProtocolVersion.V500);
                MqttZeroSessionState receiver = new("receiver");
                receiver.Connection = subscriberConnection;
                using CancellationTokenSource pumpLifetime = new();
                MqttZeroSessionEgress pump = broker.StartEgress(
                    receiver,
                    subscriberConnection,
                    pumpLifetime.Token);

                try
                {
                    await WaitUntilAsync(
                        () => broker.GetFanoutDiagnosticsForTest()
                            .EgressDrainCount > 0,
                        TestContext.Current.CancellationToken);
                    broker.ResetFanoutDiagnosticsForTest();

                    await broker.Shards![receiver.ShardId].InvokeAsync(
                        async cancellationToken =>
                        {
                            await broker.ProcessAcknowledgementCoreAsync(
                                receiver,
                                subscriberConnection,
                                new MqttZeroAcknowledgementView(
                                    MqttPacketType.PubAck,
                                    42,
                                    MqttReasonCode.Success),
                                cancellationToken: cancellationToken);
                            return true;
                        },
                        TestContext.Current.CancellationToken);

                    MqttZeroFanoutDiagnosticsSnapshot snapshot =
                        broker.GetFanoutDiagnosticsForTest();
                    Assert.Equal(
                        1,
                        snapshot.EgressSignalWithoutPendingCount);
                    Assert.Equal(0, snapshot.EgressSignalCount);
                }
                finally
                {
                    await pump.StopAsync();
                    receiver.TakeEgress();
                }
            }
            finally
            {
                AppContext.SetSwitch(
                    MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                    hadSwitch && originalSwitch);
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task QosOnePubAckDrainsPendingMessage()
        {
            MqttZeroOptions options = new()
            {
                MaxInflight = 1,
                MaxMessageQueueLength = 10
            };
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            BlockingPipeWriter subscriberWriter = new();
            await using MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                1,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "large/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            TrackingPipeWriter publisherWriter = new();
            await using MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease first = CreateQosOneLease(1);
            MqttZeroMessageLease second = CreateQosOneLease(2);
            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);

            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    first,
                    cancellationToken: TestContext.Current.CancellationToken);
                await subscriberWriter.FlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    second,
                    cancellationToken: TestContext.Current.CancellationToken);

                await broker.Shards![receiver.ShardId].InvokeAsync(
                    async cancellationToken =>
                    {
                        ushort packetIdentifier =
                            receiver.InflightMessages.Single().Key;
                        await broker.ProcessAcknowledgementCoreAsync(
                            receiver,
                            subscriberConnection,
                            new MqttZeroAcknowledgementView(
                                MqttPacketType.PubAck,
                                packetIdentifier,
                                MqttReasonCode.Success),
                            cancellationToken: cancellationToken);
                        return true;
                    },
                    TestContext.Current.CancellationToken);
                subscriberWriter.ReleaseFlush();
                await subscriberWriter.SecondFlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                await WaitUntilAsync(
                    () => receiver.PendingMessages.Count == 0 &&
                        receiver.InflightMessages.Count == 1,
                    TestContext.Current.CancellationToken);
            }
            finally
            {
                subscriberWriter.ReleaseFlush();
                await pump.StopAsync();
                first.Release();
                second.Release();
                receiver.TakeEgress();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task MessageStoreDisabledSkipsPersistenceCalls()
        {
            bool hadSwitch = AppContext.TryGetSwitch(
                MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                out bool originalSwitch);
            AppContext.SetSwitch(
                MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                true);
            try
            {
                MqttZeroOptions options = new()
                {
                    MaxMessageQueueLength = 10
                };
                CountingMessageStore store = new(enabled: false);
                await using MqttZeroBroker broker = CreateBroker(options, store);
                await broker.StartAsync(TestContext.Current.CancellationToken);
                TrackingPipeWriter subscriberWriter = new();
                await using MqttZeroBrokerClientConnection subscriberConnection = new(
                    subscriberWriter,
                    new IPEndPoint(IPAddress.Loopback, 0),
                    MqttZeroTransportKind.Tcp,
                    0,
                    32,
                    1024 * 1024,
                    TimeProvider.System, MqttProtocolVersion.V500);
                MqttZeroSessionState receiver = new(
                    "receiver",
                    options.MaxMessageQueueLength);
                receiver.Subscriptions.Add(new MqttZeroSubscription(
                    "large/#"u8.ToArray(),
                    MqttQualityOfServiceLevel.AtLeastOnce,
                    false,
                    false,
                    null));
                receiver.Connection = subscriberConnection;
                AddSession(broker, receiver);
                RebuildRoutes(broker);
                TrackingPipeWriter publisherWriter = new();
                await using MqttZeroBrokerClientConnection publisherConnection = new(
                    publisherWriter,
                    new IPEndPoint(IPAddress.Loopback, 0),
                    MqttZeroTransportKind.Tcp,
                    0,
                    32,
                    1024 * 1024,
                    TimeProvider.System, MqttProtocolVersion.V500);
                MqttZeroSessionState publisher = new("publisher");
                MqttZeroMessageLease lease = CreateQosOneLease(7);
                using CancellationTokenSource pumpLifetime = new();
                MqttZeroSessionEgress pump = broker.StartEgress(
                    receiver,
                    subscriberConnection,
                    pumpLifetime.Token);
                broker.ResetFanoutDiagnosticsForTest();

                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        lease,
                        cancellationToken: TestContext.Current.CancellationToken);
                    await WaitUntilAsync(
                        () => receiver.InflightMessages.Count == 1,
                        TestContext.Current.CancellationToken);

                    await broker.Shards![receiver.ShardId].InvokeAsync(
                        async cancellationToken =>
                        {
                            ushort packetIdentifier =
                                receiver.InflightMessages.Single().Key;
                            await broker.ProcessAcknowledgementCoreAsync(
                                receiver,
                                subscriberConnection,
                                new MqttZeroAcknowledgementView(
                                    MqttPacketType.PubAck,
                                    packetIdentifier,
                                    MqttReasonCode.Success),
                                cancellationToken: cancellationToken);
                            return true;
                        },
                        TestContext.Current.CancellationToken);
                    await WaitUntilAsync(
                        () => receiver.InflightMessages.Count == 0,
                        TestContext.Current.CancellationToken);

                    Assert.Equal(0, store.TransitionCalls);
                    Assert.Equal(0, store.DeleteCalls);
                    Assert.Equal(
                        0,
                        broker.GetFanoutDiagnosticsForTest()
                            .MessageStoreFastPathCount);
                }
                finally
                {
                    await pump.StopAsync();
                    lease.Release();
                    receiver.TakeEgress();
                }
            }
            finally
            {
                AppContext.SetSwitch(
                    MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
                    hadSwitch && originalSwitch);
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task MessageStoreEnabledPreservesPersistenceCalls()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };
            CountingMessageStore store = new(enabled: true);
            await using MqttZeroBroker broker = CreateBroker(options, store);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            TrackingPipeWriter subscriberWriter = new();
            await using MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "large/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            await using MqttZeroBrokerClientConnection publisherConnection = new(
                new TrackingPipeWriter(),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease lease = CreateQosOneLease(8);
            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);

            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    lease,
                    cancellationToken: TestContext.Current.CancellationToken);
                await WaitUntilAsync(
                    () => receiver.InflightMessages.Count == 1,
                    TestContext.Current.CancellationToken);
                await broker.Shards![receiver.ShardId].InvokeAsync(
                    async cancellationToken =>
                    {
                        ushort packetIdentifier =
                            receiver.InflightMessages.Single().Key;
                        await broker.ProcessAcknowledgementCoreAsync(
                            receiver,
                            subscriberConnection,
                            new MqttZeroAcknowledgementView(
                                MqttPacketType.PubAck,
                                packetIdentifier,
                                MqttReasonCode.Success),
                            cancellationToken: cancellationToken);
                        return true;
                    },
                    TestContext.Current.CancellationToken);
                await WaitUntilAsync(
                    () => receiver.InflightMessages.Count == 0,
                    TestContext.Current.CancellationToken);

                Assert.Equal(1, store.TransitionCalls);
                Assert.Equal(1, store.DeleteCalls);
            }
            finally
            {
                await pump.StopAsync();
                lease.Release();
                receiver.TakeEgress();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task PendingQosZeroMessagesShareOneFlush()
        {
            const int messageCount = 3;
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            TrackingPipeWriter subscriberWriter = new()
            {
                CompletionWrittenBytes = messageCount * 1024
            };
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "batch/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");

            for (int index = 0; index < messageCount; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    new ReadOnlySequence<byte>("batch/topic"u8.ToArray()),
                    ReadOnlySequence<byte>.Empty,
                    new ReadOnlySequence<byte>(new byte[1024]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    false,
                    null,
                    null);
                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        lease,
                        cancellationToken: TestContext.Current.CancellationToken);
                }
                finally
                {
                    lease.Release();
                }
            }

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            try
            {
                await subscriberWriter.Completion.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                Assert.Equal(1, subscriberWriter.FlushCount);
            }
            finally
            {
                await pump.StopAsync();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task FailedQosZeroFlushReleasesQueuedMessageExactlyOnce()
        {
            const int payloadSize = 1024;
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };
            RecordingLogger logger = new();
            TrackingArrayPool bufferPool = new();
            await using MqttZeroBroker broker = new(
                Options.Create(options),
                TimeProvider.System,
                logger,
                [],
                [],
                [],
                [],
                [],
                [],
                new MqttZeroNoopSessionStore(),
                new MqttZeroNoopMessageStore(),
                new MqttZeroNoopRetainedMessageStore(),
                new MqttZeroDefaultArrayPoolFactory());
            broker.UseArrayPool(bufferPool);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            TrackingPipeWriter subscriberWriter = new()
            {
                CompletionWrittenBytes = 1,
                FlushCompleted = true
            };
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "failed-qos-zero-flush",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "large/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            MqttZeroBrokerClientConnection publisherConnection = new(
                new TrackingPipeWriter(),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease lease = CreateQosZeroLease(
                bufferPool,
                "large/topic",
                payloadSize);
            bool leaseReleased = false;

            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    lease,
                    cancellationToken: TestContext.Current.CancellationToken);
                await subscriberWriter.Completion.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                await WaitUntilAsync(
                    () => subscriberConnection.IsClosed,
                    TestContext.Current.CancellationToken);
                Assert.IsType<IOException>(logger.LastException);

                Exception? releaseException = Record.Exception(
                    lease.Release);
                leaseReleased = true;
                Assert.Null(releaseException);
                Assert.Equal(0, bufferPool.OutstandingBytes);
            }
            finally
            {
                if (!leaseReleased)
                {
                    try
                    {
                        lease.Release();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }

                await pump.StopAsync();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task PendingMessagesResumeAfterBatchLimitedAsyncFlush()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10,
                OutboundBatchMessages = 1
            };
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            BlockingPipeWriter subscriberWriter = new();
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "batch/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");

            for (int index = 0; index < 2; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    new ReadOnlySequence<byte>("batch/topic"u8.ToArray()),
                    ReadOnlySequence<byte>.Empty,
                    new ReadOnlySequence<byte>(new byte[1024]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    false,
                    null,
                    null);
                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        lease,
                        cancellationToken: TestContext.Current.CancellationToken);
                }
                finally
                {
                    lease.Release();
                }
            }

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            try
            {
                await subscriberWriter.FlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                Assert.InRange(
                    subscriberWriter.WrittenBytesAtFirstFlush,
                    1024,
                    1500);
                subscriberWriter.ReleaseFlush();
                await subscriberWriter.SecondFlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
            }
            finally
            {
                await pump.StopAsync();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task OutboundBatchMessagesHonorsConfiguredLimit()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10,
                OutboundBatchMessages = 2
            };

            await AssertQosZeroBatchFlushCountAsync(
                options,
                messageCount: 5,
                payloadSize: 1024,
                expectedFlushCount: 3,
                TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 5_000)]
        public async Task OutboundBatchBytesUsesEncodedLength()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10,
                OutboundBatchBytes = 1500,
                OutboundBatchMessages = 10
            };

            await AssertQosZeroBatchFlushCountAsync(
                options,
                messageCount: 5,
                payloadSize: 1024,
                expectedFlushCount: 5,
                TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 5_000)]
        public async Task LargeMessageBacklogUsesConfiguredBudget()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };

            await AssertQosZeroBatchFlushCountAsync(
                options,
                messageCount: 5,
                payloadSize: 64 * 1024,
                expectedFlushCount: 1,
                TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 5_000)]
        public async Task VeryLargeMessageBacklogHonorsConfiguredBudget()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };

            await AssertQosZeroBatchFlushCountAsync(
                options,
                messageCount: 4,
                payloadSize: 128 * 1024,
                expectedFlushCount: 2,
                TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 5_000)]
        public async Task ThirtyTwoKilobyteBacklogUsesConfiguredBudget()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };

            await AssertQosZeroBatchFlushCountAsync(
                options,
                messageCount: 5,
                payloadSize: 32 * 1024,
                expectedFlushCount: 1,
                TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 5_000)]
        public async Task ThreeLargeMessagesShareOneFlush()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };

            await AssertQosZeroBatchFlushCountAsync(
                options,
                messageCount: 3,
                payloadSize: 128 * 1024,
                expectedFlushCount: 1,
                TestContext.Current.CancellationToken);
        }

        [Fact(Timeout = 5_000)]
        public async Task LargeMessageBacklogHonorsEncodedByteLimit()
        {
            const int messageCount = 8;
            const int payloadSize = 64 * 1024;
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 20
            };
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            TrackingPipeWriter subscriberWriter = new()
            {
                CompletionWrittenBytes = messageCount * payloadSize
            };
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * 1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "batch/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * 1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");

            for (int index = 0; index < messageCount; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    new ReadOnlySequence<byte>("batch/topic"u8.ToArray()),
                    ReadOnlySequence<byte>.Empty,
                    new ReadOnlySequence<byte>(new byte[payloadSize]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    false,
                    null,
                    null);
                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        lease,
                        cancellationToken: TestContext.Current.CancellationToken);
                }
                finally
                {
                    lease.Release();
                }
            }

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            try
            {
                await subscriberWriter.Completion.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                Assert.Equal(2, subscriberWriter.FlushCount);
            }
            finally
            {
                await pump.StopAsync();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task QosOneLargeMessagesShareOneFlushAndDrainOnPubAck()
        {
            const int payloadSize = 64 * 1024;
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            TrackingPipeWriter subscriberWriter = new()
            {
                CompletionWrittenBytes = 2 * payloadSize
            };
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * 1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "batch/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * 1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");

            for (int index = 0; index < 2; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    new ReadOnlySequence<byte>("batch/topic"u8.ToArray()),
                    ReadOnlySequence<byte>.Empty,
                    new ReadOnlySequence<byte>(new byte[payloadSize]),
                    MqttQualityOfServiceLevel.AtLeastOnce,
                    false,
                    null,
                    null);
                lease.PacketIdentifier = (ushort)(index + 1);
                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        lease,
                        cancellationToken: TestContext.Current.CancellationToken);
                }
                finally
                {
                    lease.Release();
                }
            }

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            try
            {
                await subscriberWriter.Completion.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                Assert.Equal(1, subscriberWriter.FlushCount);
                Assert.Equal(2, receiver.InflightMessages.Count);

                await broker.Shards![receiver.ShardId].InvokeAsync(
                    async cancellationToken =>
                    {
                        ushort[] packetIdentifiers =
                            receiver.InflightMessages
                                .Select(pair => pair.Key)
                                .ToArray();
                        foreach (ushort packetIdentifier in packetIdentifiers)
                        {
                            await broker.ProcessAcknowledgementCoreAsync(
                                receiver,
                                subscriberConnection,
                                new MqttZeroAcknowledgementView(
                                    MqttPacketType.PubAck,
                                    packetIdentifier,
                                    MqttReasonCode.Success),
                                cancellationToken: cancellationToken);
                        }

                        return true;
                    },
                    TestContext.Current.CancellationToken);
                Assert.Equal(0, receiver.InflightMessages.Count);
                Assert.Equal(0, receiver.PendingMessages.Count);
            }
            finally
            {
                await pump.StopAsync();
                await subscriberConnection.DisposeAsync();
                await publisherConnection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task MixedSmallThenLargeMessagesShareOneBatch()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };

            IReadOnlyList<int> flushSizes =
                await GetQosZeroBatchFlushSizesAsync(
                    options,
                    [1024, 64 * 1024, 64 * 1024],
                    TestContext.Current.CancellationToken);

            Assert.Single(flushSizes);
            Assert.InRange(flushSizes[0], 128 * 1024, 136 * 1024);
        }

        [Fact(Timeout = 5_000)]
        public async Task MixedLargeThenSmallMessagesPreserveBatchOrder()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };

            IReadOnlyList<int> flushSizes =
                await GetQosZeroBatchFlushSizesAsync(
                    options,
                    [64 * 1024, 1024, 1024],
                    TestContext.Current.CancellationToken);

            Assert.Single(flushSizes);
            Assert.InRange(flushSizes[0], 64 * 1024, 70 * 1024);
        }

        [Fact(Timeout = 5_000)]
        public async Task AlternatingSmallAndLargeMessagesKeepQueueOrder()
        {
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10
            };

            IReadOnlyList<int> flushSizes =
                await GetQosZeroBatchFlushSizesAsync(
                    options,
                    [1024, 64 * 1024, 1024, 64 * 1024],
                    TestContext.Current.CancellationToken);

            Assert.Single(flushSizes);
            Assert.InRange(flushSizes[0], 128 * 1024, 136 * 1024);
        }

        [Fact(Timeout = 5_000)]
        public async Task ConcurrentControlPacketRegistersPriorityWaiter()
        {
            BlockingPipeWriter writer = new();
            MqttZeroBrokerClientConnection connection = new(
                writer,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>("priority/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[1024]),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                null,
                null);
            MqttZeroQueuedMessage message = MqttZeroQueuedMessage.Rent(
                lease,
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                null,
                null);
            try
            {
                Task publish = connection.SendPublishAsync(
                    message,
                    false,
                    TestContext.Current.CancellationToken).AsTask();
                await writer.FlushStarted.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                Task subAck = connection.SendSubAckAsync(
                    new MqttSubAckPacket
                    {
                        PacketIdentifier = 1,
                        ReasonCodes = new byte[] { 0 }
                    },
                    TestContext.Current.CancellationToken).AsTask();
                await Task.Delay(
                    TimeSpan.FromMilliseconds(50),
                    TestContext.Current.CancellationToken);
                writer.ReleaseFlush();
                await Task.WhenAll(publish, subAck).WaitAsync(
                    TimeSpan.FromSeconds(2),
                    TestContext.Current.CancellationToken);
                Assert.False(connection.HasPendingControlWrites);
            }
            finally
            {
                writer.ReleaseFlush();
                message.Release();
                lease.Release();
                await connection.DisposeAsync();
            }
        }

        [Fact(Timeout = 5_000)]
        public async Task AttachedConnectionRoutesControlPacketsThroughEgress()
        {
            await using MqttZeroEventLoop shard = new(0, 32);
            await using MqttZeroEgressScheduler scheduler = new(
                shard,
                diagnostics: null);
            TrackingPipeWriter writer = new();
            MqttZeroBrokerClientConnection connection = new(
                writer,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            int egressFrameCount = 0;
            await using MqttZeroSessionEgress egress = new(
                scheduler,
                async (frames, cancellationToken) =>
                {
                    Interlocked.Add(ref egressFrameCount, frames.Count);
                    await Task.CompletedTask.ConfigureAwait(false);
                },
                _ => ValueTask.FromResult(false),
                _ => { });

            try
            {
                connection.AttachEgress(egress);

                await connection.SendPubAckAsync(
                    1,
                    MqttReasonCode.Success,
                    TestContext.Current.CancellationToken);
                await connection.SendConnAckAsync(
                    new MqttConnAckPacket
                    {
                        ReasonCode = MqttReasonCode.Success
                    },
                    TestContext.Current.CancellationToken);
                await connection.SendDisconnectAsync(
                    new MqttDisconnectPacket
                    {
                        ReasonCode = MqttReasonCode.Success
                    },
                    TestContext.Current.CancellationToken);

                // PUBACK is handed to the egress without waiting for the write,
                // so the third frame may arrive asynchronously and may share the
                // batch with CONNACK.
                for (int attempt = 0; attempt < 100; attempt++)
                {
                    if (Volatile.Read(ref egressFrameCount) == 3)
                    {
                        break;
                    }

                    await Task.Delay(
                        TimeSpan.FromMilliseconds(10),
                        TestContext.Current.CancellationToken);
                }

                Assert.Equal(3, Volatile.Read(ref egressFrameCount));
            }
            finally
            {
                await connection.DisposeAsync();
            }
        }

        [Fact]
        public async Task QosZeroOfflineDropReleasesOwnedLease()
        {
            const int payloadSize = 1024;
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 10,
                StoreQos0InQueue = false
            };
            TrackingArrayPool bufferPool = new();
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System,
                arrayPool: bufferPool);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            MqttZeroSessionState receiver = new(
                "offline-qos-zero",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "drop/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            MqttZeroBrokerClientConnection publisherConnection = new(
                new TrackingPipeWriter(),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease lease = CreateQosZeroLease(
                bufferPool,
                "drop/topic",
                payloadSize);
            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    lease,
                    cancellationToken: TestContext.Current.CancellationToken);
            }
            finally
            {
                lease.Release();
                await publisherConnection.DisposeAsync();
            }

            Assert.Equal(0, receiver.PendingMessages.Count);
            Assert.Equal(0, bufferPool.OutstandingBytes);
        }

        [Fact]
        public async Task QueueEvictionReleasesOwnedLease()
        {
            const int payloadSize = 1024;
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 1,
                StoreQos0InQueue = true
            };
            TrackingArrayPool bufferPool = new();
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System,
                arrayPool: bufferPool);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            MqttZeroSessionState receiver = new(
                "evicting-qos-zero",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "evict/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            MqttZeroBrokerClientConnection publisherConnection = new(
                new TrackingPipeWriter(),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease first = CreateQosZeroLease(
                bufferPool,
                "evict/topic",
                payloadSize);
            MqttZeroMessageLease second = CreateQosZeroLease(
                bufferPool,
                "evict/topic",
                payloadSize);
            bool firstReleased = false;
            bool secondReleased = false;
            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    first,
                    cancellationToken: TestContext.Current.CancellationToken);
                first.Release();
                firstReleased = true;
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    second,
                    cancellationToken: TestContext.Current.CancellationToken);
                second.Release();
                secondReleased = true;

                Assert.Equal(1, receiver.PendingMessages.Count);
                MqttZeroQueuedMessage queued =
                    receiver.PendingMessages.Dequeue();
                queued.Release();

                Assert.Equal(0, bufferPool.OutstandingBytes);
            }
            finally
            {
                if (!firstReleased)
                {
                    first.Release();
                }

                if (!secondReleased)
                {
                    second.Release();
                }

                await publisherConnection.DisposeAsync();
            }
        }

        [Fact]
        public async Task ConnectionSwapBetweenDeliveriesUsesCurrentMaximumPacketSize()
        {
            const int payloadSize = 64 * 1024;
            MqttZeroOptions options = new()
            {
                MaxMessageQueueLength = 4,
                StoreQos0InQueue = true
            };
            TrackingArrayPool bufferPool = new();
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System,
                arrayPool: bufferPool);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            MqttZeroSessionState receiver = new(
                "swapping-qos-zero",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "swap/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            MqttZeroBrokerClientConnection firstConnection = new(
                new TrackingPipeWriter(),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * payloadSize,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroBrokerClientConnection secondConnection = new(
                new TrackingPipeWriter(),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * payloadSize,
                TimeProvider.System, MqttProtocolVersion.V500);
            receiver.Connection = firstConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            MqttZeroBrokerClientConnection publisherConnection = new(
                new TrackingPipeWriter(),
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * payloadSize,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");
            MqttZeroMessageLease first = CreateQosZeroLease(
                bufferPool,
                "swap/topic",
                payloadSize);
            MqttZeroMessageLease second = CreateQosZeroLease(
                bufferPool,
                "swap/topic",
                payloadSize);
            try
            {
                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    first,
                    cancellationToken: TestContext.Current.CancellationToken);
                receiver.Connection = secondConnection;

                await broker.RoutePublishLeaseAsync(
                    publisher,
                    publisherConnection,
                    second,
                    cancellationToken: TestContext.Current.CancellationToken);

                Assert.Equal(2, receiver.PendingMessages.Count);
                while (receiver.PendingMessages.Count > 0)
                {
                    MqttZeroQueuedMessage queued =
                        receiver.PendingMessages.Dequeue();
                    queued.Release();
                }
            }
            finally
            {
                first.Release();
                second.Release();
                await publisherConnection.DisposeAsync();
                await firstConnection.DisposeAsync();
                await secondConnection.DisposeAsync();
            }
        }

        private static MqttZeroMessageLease CreateQosZeroLease()
        {
            return MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>("large/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[64 * 1024]),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                null,
                null);
        }

        private static MqttZeroMessageLease CreateQosOneLease(
            ushort packetIdentifier)
        {
            MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>("large/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[1024]),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                null,
                null);
            lease.PacketIdentifier = packetIdentifier;
            return lease;
        }

        private static MqttZeroBroker CreateBroker(
            MqttZeroOptions options,
            IMqttZeroMessageStore messageStore)
        {
            MqttZeroBroker broker = new(
                Options.Create(options),
                TimeProvider.System,
                new RecordingLogger(),
                [],
                [],
                [],
                [],
                [],
                [],
                new MqttZeroNoopSessionStore(),
                messageStore,
                new MqttZeroNoopRetainedMessageStore(),
                new MqttZeroDefaultArrayPoolFactory());
            return broker;
        }

        private static MqttZeroMessageLease CreateQosZeroLease(
            ArrayPool<byte> bufferPool,
            string topic,
            int payloadSize)
        {
            return MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>(System.Text.Encoding.UTF8.GetBytes(topic)),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>(new byte[payloadSize]),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                null,
                null,
                bufferPool);
        }

        private static async Task WaitUntilAsync(
            Func<bool> predicate,
            CancellationToken cancellationToken)
        {
            using CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(2));
            while (!predicate())
            {
                await Task.Delay(
                    TimeSpan.FromMilliseconds(10),
                    timeout.Token);
            }
        }

        private static async Task AssertQosZeroBatchFlushCountAsync(
            MqttZeroOptions options,
            int messageCount,
            int payloadSize,
            int expectedFlushCount,
            CancellationToken cancellationToken)
        {
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(cancellationToken);
            TrackingPipeWriter subscriberWriter = new()
            {
                CompletionWrittenBytes = messageCount * payloadSize
            };
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "batch/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");

            await QueueQosZeroMessagesAsync(
                broker,
                publisher,
                publisherConnection,
                messageCount,
                payloadSize,
                cancellationToken);

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            try
            {
                await subscriberWriter.Completion.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    cancellationToken);
                Assert.Equal(
                    expectedFlushCount,
                    subscriberWriter.FlushCount);
            }
            finally
            {
                await pump.StopAsync();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        private static async Task<IReadOnlyList<int>>
            GetQosZeroBatchFlushSizesAsync(
                MqttZeroOptions options,
                IReadOnlyList<int> payloadSizes,
                CancellationToken cancellationToken)
        {
            await using MqttZeroBroker broker = MqttZeroBroker.Create(
                options,
                TimeProvider.System);
            await broker.StartAsync(cancellationToken);
            TrackingPipeWriter subscriberWriter = new()
            {
                CompletionWrittenBytes = payloadSizes.Sum()
            };
            MqttZeroBrokerClientConnection subscriberConnection = new(
                subscriberWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * 1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState receiver = new(
                "receiver",
                options.MaxMessageQueueLength);
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "batch/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            receiver.Connection = subscriberConnection;
            AddSession(broker, receiver);
            RebuildRoutes(broker);
            TrackingPipeWriter publisherWriter = new();
            MqttZeroBrokerClientConnection publisherConnection = new(
                publisherWriter,
                new IPEndPoint(IPAddress.Loopback, 0),
                MqttZeroTransportKind.Tcp,
                0,
                32,
                2 * 1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState publisher = new("publisher");

            for (int index = 0; index < payloadSizes.Count; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    new ReadOnlySequence<byte>("batch/topic"u8.ToArray()),
                    ReadOnlySequence<byte>.Empty,
                    new ReadOnlySequence<byte>(
                        new byte[payloadSizes[index]]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    false,
                    null,
                    null);
                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        lease,
                        cancellationToken: cancellationToken);
                }
                finally
                {
                    lease.Release();
                }
            }

            using CancellationTokenSource pumpLifetime = new();
            MqttZeroSessionEgress pump = broker.StartEgress(
                receiver,
                subscriberConnection,
                pumpLifetime.Token);
            try
            {
                await subscriberWriter.Completion.WaitAsync(
                    TimeSpan.FromSeconds(2),
                    cancellationToken);
                return subscriberWriter.FlushWrittenBytes.ToArray();
            }
            finally
            {
                await pump.StopAsync();
                await publisherConnection.DisposeAsync();
                await subscriberConnection.DisposeAsync();
            }
        }

        private static async Task QueueQosZeroMessagesAsync(
            MqttZeroBroker broker,
            MqttZeroSessionState publisher,
            MqttZeroBrokerClientConnection publisherConnection,
            int messageCount,
            int payloadSize,
            CancellationToken cancellationToken)
        {
            for (int index = 0; index < messageCount; index++)
            {
                MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                    new ReadOnlySequence<byte>("batch/topic"u8.ToArray()),
                    ReadOnlySequence<byte>.Empty,
                    new ReadOnlySequence<byte>(new byte[payloadSize]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    false,
                    null,
                    null);
                try
                {
                    await broker.RoutePublishLeaseAsync(
                        publisher,
                        publisherConnection,
                        lease,
                        cancellationToken: cancellationToken);
                }
                finally
                {
                    lease.Release();
                }
            }
        }

        private static void AddSession(
            MqttZeroBroker broker,
            MqttZeroSessionState session)
        {
            FieldInfo sessionsField = typeof(MqttZeroBroker).GetField(
                "_sessions",
                BindingFlags.Instance | BindingFlags.NonPublic)!;
            ConcurrentDictionary<string, MqttZeroSessionState> sessions =
                (ConcurrentDictionary<string, MqttZeroSessionState>)sessionsField
                    .GetValue(broker)!;
            sessions[session.ClientId] = session;
        }

        private static void RebuildRoutes(MqttZeroBroker broker)
        {
            broker.ResetRouteEpochFromSessionsAsync()
                .AsTask()
                .GetAwaiter()
                .GetResult();
        }

        private sealed class BlockingPipeWriter : PipeWriter
        {
            private readonly TaskCompletionSource _flushRelease = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _flushStarted = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _secondFlushStarted = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            private byte[] _buffer = new byte[1024];
            private int _blockNextPublish = 1;
            private int _flushCount;
            private int _firstFlushWrittenBytes;
            private int _flushOffset;
            private int _written;

            public Task FlushStarted
            {
                get
                {
                    return _flushStarted.Task;
                }
            }

            public Task SecondFlushStarted
            {
                get
                {
                    return _secondFlushStarted.Task;
                }
            }

            public void ReleaseFlush()
            {
                _flushRelease.TrySetResult();
            }

            public int WrittenBytesAtFirstFlush
            {
                get
                {
                    return Volatile.Read(ref _firstFlushWrittenBytes);
                }
            }

            public override void Advance(int bytes)
            {
                _written += bytes;
            }

            public override void CancelPendingFlush()
            {
                ReleaseFlush();
            }

            public override void Complete(Exception? exception = null)
            {
            }

            public override ValueTask CompleteAsync(Exception? exception = null)
            {
                return ValueTask.CompletedTask;
            }

            public override async ValueTask<FlushResult> FlushAsync(
                CancellationToken cancellationToken = default)
            {
                if (Interlocked.Increment(ref _flushCount) == 2)
                {
                    _secondFlushStarted.TrySetResult();
                }
                else
                {
                    Volatile.Write(
                        ref _firstFlushWrittenBytes,
                        _written);
                }

                bool block = _written > _flushOffset &&
                    (_buffer[_flushOffset] >> 4) == 3 &&
                    Interlocked.Exchange(ref _blockNextPublish, 0) != 0;
                _flushOffset = _written;
                if (!block)
                {
                    return new FlushResult(false, false);
                }

                _flushStarted.TrySetResult();
                await _flushRelease.Task.WaitAsync(cancellationToken);
                return new FlushResult(false, false);
            }

            public override Memory<byte> GetMemory(int sizeHint = 0)
            {
                EnsureCapacity(sizeHint);
                return _buffer.AsMemory(_written);
            }

            public override Span<byte> GetSpan(int sizeHint = 0)
            {
                EnsureCapacity(sizeHint);
                return _buffer.AsSpan(_written);
            }

            public override ValueTask<FlushResult> WriteAsync(
                ReadOnlyMemory<byte> source,
                CancellationToken cancellationToken = default)
            {
                EnsureCapacity(source.Length);
                source.Span.CopyTo(_buffer.AsSpan(_written));
                _written += source.Length;
                return FlushAsync(cancellationToken);
            }

            private void EnsureCapacity(int sizeHint)
            {
                int required = _written + Math.Max(sizeHint, 1);
                if (required <= _buffer.Length)
                {
                    return;
                }

                Array.Resize(ref _buffer, Math.Max(required, _buffer.Length * 2));
            }
        }

        private sealed class RecordingLogger : ILogger<MqttZeroBroker>
        {
            public Exception? LastException { get; private set; }

            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
            {
                return null;
            }

            public bool IsEnabled(LogLevel logLevel)
            {
                return true;
            }

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (exception != null)
                {
                    LastException = exception;
                }
            }
        }

        private sealed class CountingMessageStore : InMemoryMessageStore
        {
            private readonly bool _enabled;

            public CountingMessageStore(bool enabled)
            {
                _enabled = enabled;
            }

            public int DeleteCalls
            {
                get
                {
                    return DeleteAttempts;
                }
            }

            public override bool IsEnabled
            {
                get
                {
                    return _enabled;
                }
            }
        }

        private sealed class TrackingPipeWriter : PipeWriter
        {
            private readonly TaskCompletionSource _completion = new(
                TaskCreationOptions.RunContinuationsAsynchronously);
            private byte[] _buffer = new byte[1024];
            private int _flushedWritten;
            private int _written;

            public Task Completion
            {
                get
                {
                    return _completion.Task;
                }
            }

            public int CompletionWrittenBytes { get; set; } = int.MaxValue;

            public int FlushCount { get; private set; }

            public List<int> FlushWrittenBytes { get; } = [];

            public bool FlushCompleted { get; set; }

            public ReadOnlySequence<byte> WrittenSequence
            {
                get
                {
                    return new ReadOnlySequence<byte>(
                        _buffer.AsMemory(0, _written));
                }
            }

            public override void Advance(int bytes)
            {
                _written += bytes;
            }

            public override void CancelPendingFlush()
            {
            }

            public override void Complete(Exception? exception = null)
            {
            }

            public override ValueTask CompleteAsync(Exception? exception = null)
            {
                return ValueTask.CompletedTask;
            }

            public override ValueTask<FlushResult> FlushAsync(
                CancellationToken cancellationToken = default)
            {
                FlushCount++;
                FlushWrittenBytes.Add(_written - _flushedWritten);
                _flushedWritten = _written;
                if (_written >= CompletionWrittenBytes)
                {
                    _completion.TrySetResult();
                }

                return ValueTask.FromResult(
                    new FlushResult(
                        isCanceled: false,
                        isCompleted: FlushCompleted));
            }

            public override Memory<byte> GetMemory(int sizeHint = 0)
            {
                EnsureCapacity(sizeHint);
                return _buffer.AsMemory(_written);
            }

            public override Span<byte> GetSpan(int sizeHint = 0)
            {
                EnsureCapacity(sizeHint);
                return _buffer.AsSpan(_written);
            }

            public override ValueTask<FlushResult> WriteAsync(
                ReadOnlyMemory<byte> source,
                CancellationToken cancellationToken = default)
            {
                EnsureCapacity(source.Length);
                source.Span.CopyTo(_buffer.AsSpan(_written));
                _written += source.Length;
                return ValueTask.FromResult(new FlushResult(false, false));
            }

            private void EnsureCapacity(int sizeHint)
            {
                int required = _written + Math.Max(sizeHint, 1);
                if (required <= _buffer.Length)
                {
                    return;
                }

                Array.Resize(ref _buffer, Math.Max(required, _buffer.Length * 2));
            }
        }
    }
}

