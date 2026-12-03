using MqttQualityOfServiceLevel = MqttZero.Protocol.MqttQualityOfServiceLevel;
using MqttZero.Server;
using MqttZero.Server.Broker;
using MqttZero.Server.Clients;
using MqttZero.Server.Retained;
using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Routing;
using MqttZero.Server.Sessions;
using MqttZero.Tests.Support;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Reflection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using MqttZero.AspNetCore;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Broker
{
    public sealed class BrokerLifecycleTests
    {
        [Fact(Timeout = 30_000)]
        public async Task QosOneFastPublishRecordsPubAckStages()
        {
            using MqttZeroFanoutDiagnostics diagnostics = new(true);
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System,
                diagnostics: diagnostics);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            Pipe input = new();
            Pipe output = new();
            Task accept = broker.AcceptConnectionAsync(
                CreateTransport(input, output),
                TestContext.Current.CancellationToken).AsTask();
            try
            {
                await WritePacketAsync(
                    input.Writer,
                    new MqttConnectPacket
                    {
                        ClientId = new ReadOnlySequence<byte>(
                            "qos1-diag-publisher"u8.ToArray()),
                        CleanStart = true
                    },
                    TestContext.Current.CancellationToken);
                _ = await ReadConnAckAsync(
                    output.Reader,
                    TestContext.Current.CancellationToken);

                await WritePacketAsync(
                    input.Writer,
                    new MqttPublishPacket
                    {
                        TopicName = new ReadOnlySequence<byte>(
                            "qos1/diagnostics"u8.ToArray()),
                        Payload = new ReadOnlySequence<byte>(
                            "payload"u8.ToArray()),
                        QualityOfServiceLevel =
                            MqttQualityOfServiceLevel.AtLeastOnce,
                        PacketIdentifier = 42
                    },
                    TestContext.Current.CancellationToken);
                _ = await ReadPubAckAsync(
                    output.Reader,
                    TestContext.Current.CancellationToken);

                MqttZeroFanoutDiagnosticsSnapshot snapshot =
                    broker.GetFanoutDiagnosticsForTest();
                Assert.Equal(1, snapshot.Qos1PublishAckCount);
                Assert.Equal(1, snapshot.Qos1PubAckWriteCount);
                Assert.Equal(
                    1,
                    snapshot.Qos1PubAckDirectCount +
                    snapshot.Qos1PubAckQueuedCount);
                Assert.True(
                    snapshot.Qos1PublishToPubAckSubmittedP50Microseconds >
                    0);
                Assert.True(
                    snapshot.Qos1PubAckWriteP50Microseconds > 0);
            }
            finally
            {
                await input.Writer.CompleteAsync();
                await broker.StopAsync(
                    TestContext.Current.CancellationToken);
                await accept;
                await output.Reader.CompleteAsync();
                await broker.DisposeAsync();
            }
        }

        [Fact(Timeout = 30_000)]
        public async Task BackgroundFanoutFailureKeepsTheBrokerRunning()
        {
            ThrowingEnqueueInterceptor interceptor = new();
            await using MqttZeroBroker broker =
                MqttZeroBrokerTestFactory.CreateWithEnqueueInterceptor(
                    interceptor);
            await broker.StartAsync(TestContext.Current.CancellationToken);

            await PublishQosOneToSubscriberAsync(broker);
            await interceptor.WaitForFailureAsync();
            await Task.Delay(
                TimeSpan.FromMilliseconds(200),
                TestContext.Current.CancellationToken);
            Assert.Equal(MqttZeroBrokerState.Running, broker.State);

            await broker.StopAsync(TestContext.Current.CancellationToken)
                .AsTask()
                .WaitAsync(
                    TimeSpan.FromSeconds(5),
                    TestContext.Current.CancellationToken);
            Assert.Equal(MqttZeroBrokerState.Stopped, broker.State);
        }

        [Fact]
        public async Task LifecycleTransitionsAndSnapshotsAreAvailable()
        {
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System);

            await broker.StartAsync(TestContext.Current.CancellationToken);

            Assert.Equal(MqttZeroBrokerState.Running, broker.State);
            Assert.Empty(broker.GetClientSnapshots());

            await broker.PublishAsync(
                "devices/a",
                new ReadOnlySequence<byte>("payload"u8.ToArray()),
                MqttQualityOfServiceLevel.AtMostOnce,
                true,
                TestContext.Current.CancellationToken);
            MqttZeroRetainedMessageSnapshot retained = Assert.Single(broker.GetRetainedMessageSnapshots());
            Assert.Equal("devices/a", retained.Topic);
            Assert.Equal(7, retained.PayloadLength);

            await broker.PublishAsync(
                "devices/a",
                ReadOnlySequence<byte>.Empty,
                MqttQualityOfServiceLevel.AtMostOnce,
                true,
                TestContext.Current.CancellationToken);
            Assert.Empty(broker.GetRetainedMessageSnapshots());

            await broker.StopAsync(TestContext.Current.CancellationToken);
            Assert.Equal(MqttZeroBrokerState.Stopped, broker.State);
        }

        [Fact]
        public async Task HealthCheckReportsBrokerState()
        {
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System);
            MqttZeroHealthCheck healthCheck = new(broker);

            HealthCheckResult stopped = await healthCheck.CheckHealthAsync(
                new HealthCheckContext(),
                TestContext.Current.CancellationToken);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            HealthCheckResult running = await healthCheck.CheckHealthAsync(
                new HealthCheckContext(),
                TestContext.Current.CancellationToken);

            Assert.Equal(HealthStatus.Unhealthy, stopped.Status);
            Assert.Equal(HealthStatus.Healthy, running.Status);
        }

        [Fact]
        public async Task BrokerCanRestartAfterStopButNotAfterDispose()
        {
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            await broker.StopAsync(TestContext.Current.CancellationToken);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            Assert.Equal(MqttZeroBrokerState.Running, broker.State);
            await broker.DisposeAsync();

            await Assert.ThrowsAsync<ObjectDisposedException>(
                async () => await broker.StartAsync(
                    TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task BrokerStartsAndStopsShardSetWithLifecycle()
        {
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions
                {
                    EventLoopShardCount = 2
                },
                TimeProvider.System);

            await broker.StartAsync(TestContext.Current.CancellationToken);
            Assert.Equal(2, broker.ShardCount);
            Assert.NotNull(broker.Shards);

            await broker.StopAsync(TestContext.Current.CancellationToken);
            Assert.Equal(0, broker.ShardCount);
            Assert.Null(broker.Shards);

            await broker.StartAsync(TestContext.Current.CancellationToken);
            Assert.Equal(2, broker.ShardCount);
            await broker.DisposeAsync();
        }

        [Fact(Timeout = 30_000)]
        public async Task StopDrainsConnectionBeforeConnectCompletes()
        {
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            Pipe input = new();
            Pipe output = new();
            Task accept = broker.AcceptConnectionAsync(
                CreateTransport(input, output),
                CancellationToken.None).AsTask();

            Assert.Equal(1, broker.ActiveConnectionCount);
            Assert.Equal(0, broker.ConnectedClientCount);
            await broker.StopAsync(TestContext.Current.CancellationToken);
            await accept;

            Assert.Equal(0, broker.ActiveConnectionCount);
            Assert.Equal(0, broker.ConnectedClientCount);
            Assert.Equal(MqttZeroBrokerState.Stopped, broker.State);
            await broker.DisposeAsync();
        }

        [Fact(Timeout = 30_000)]
        public async Task ConcurrentStopAndDisposeDrainConnectedClient()
        {
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions(),
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            Pipe input = new();
            Pipe output = new();
            Task accept = broker.AcceptConnectionAsync(
                CreateTransport(input, output),
                CancellationToken.None).AsTask();
            ArrayBufferWriter<byte> writer = new();
            MqttPacketCodec.Encode(
                new MqttConnectPacket
                {
                    ClientId = new ReadOnlySequence<byte>("lifecycle-client"u8.ToArray()),
                    CleanStart = true
                },
                MqttProtocolVersion.V500,
                writer);
            await input.Writer.WriteAsync(
                writer.WrittenMemory,
                TestContext.Current.CancellationToken);
            _ = await ReadConnAckAsync(
                output.Reader,
                TestContext.Current.CancellationToken);
            await WaitForConnectedClientCountAsync(
                broker,
                1,
                TestContext.Current.CancellationToken);

            Task stop = broker.StopAsync(
                TestContext.Current.CancellationToken).AsTask();
            Task dispose = broker.DisposeAsync().AsTask();
            await Task.WhenAll(stop, dispose, accept);

            Assert.Equal(0, broker.ActiveConnectionCount);
            Assert.Equal(0, broker.ConnectedClientCount);
            Assert.Equal(MqttZeroBrokerState.Stopped, broker.State);
        }

        [Fact(Timeout = 30_000)]
        public async Task ActiveConnectionLimitRejectsBeforeConnect()
        {
            MqttZeroBroker broker = MqttZeroBroker.Create(
                new MqttZeroOptions
                {
                    MaxActiveConnections = 1
                },
                TimeProvider.System);
            await broker.StartAsync(TestContext.Current.CancellationToken);
            Pipe firstInput = new();
            Pipe firstOutput = new();
            Task firstAccept = broker.AcceptConnectionAsync(
                CreateTransport(firstInput, firstOutput),
                CancellationToken.None).AsTask();
            Pipe secondInput = new();
            Pipe secondOutput = new();

            await broker.AcceptConnectionAsync(
                CreateTransport(secondInput, secondOutput),
                CancellationToken.None);

            Assert.Equal(1, broker.ActiveConnectionCount);
            Assert.Equal(0, broker.ConnectedClientCount);
            await broker.StopAsync(TestContext.Current.CancellationToken);
            await firstAccept;
            await broker.DisposeAsync();
        }

        private static async Task<MqttConnAckPacket> ReadConnAckAsync(
            PipeReader reader,
            CancellationToken cancellationToken)
        {
            while (true)
            {
                ReadResult result = await reader.ReadAsync(cancellationToken);
                if (MqttPacketCodec.TryDecode(
                    result.Buffer,
                    MqttProtocolVersion.V500,
                    out MqttPacket? packet,
                    out long consumed))
                {
                    reader.AdvanceTo(result.Buffer.GetPosition(consumed));
                    return Assert.IsType<MqttConnAckPacket>(packet);
                }

                reader.AdvanceTo(result.Buffer.Start, result.Buffer.End);
                if (result.IsCompleted)
                {
                    throw new EndOfStreamException();
                }
            }
        }

        private static async Task WritePacketAsync(
            PipeWriter writer,
            MqttPacket packet,
            CancellationToken cancellationToken)
        {
            ArrayBufferWriter<byte> buffer = new();
            MqttPacketCodec.Encode(packet, MqttProtocolVersion.V500, buffer);
            await writer.WriteAsync(
                buffer.WrittenMemory,
                cancellationToken);
        }

        private static async Task<MqttPubAckPacket> ReadPubAckAsync(
            PipeReader reader,
            CancellationToken cancellationToken)
        {
            while (true)
            {
                ReadResult result = await reader.ReadAsync(
                    cancellationToken);
                if (MqttPacketCodec.TryDecode(
                    result.Buffer,
                    MqttProtocolVersion.V500,
                    out MqttPacket? packet,
                    out long consumed))
                {
                    reader.AdvanceTo(result.Buffer.GetPosition(consumed));
                    return Assert.IsType<MqttPubAckPacket>(packet);
                }

                reader.AdvanceTo(result.Buffer.Start, result.Buffer.End);
                if (result.IsCompleted)
                {
                    throw new EndOfStreamException();
                }
            }
        }

        private static MqttZeroTransportConnection CreateTransport(
            Pipe input,
            Pipe output)
        {
            return new MqttZeroTransportConnection
            {
                Input = input.Reader,
                Output = output.Writer,
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 0)
            };
        }

        private static async Task PublishQosOneToSubscriberAsync(
            MqttZeroBroker broker)
        {
            MqttZeroSessionState receiver =
                broker.CreateSessionState("background-receiver");
            receiver.Subscriptions.Add(new MqttZeroSubscription(
                "failure/#"u8.ToArray(),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
            AddSession(broker, receiver);
            await broker.ResetRouteEpochFromSessionsAsync();
            PipeWriter writer = PipeWriter.Create(Stream.Null);
            await using MqttZeroClientConnection senderConnection = new(
                writer,
                new IPEndPoint(IPAddress.Loopback, 0),
                false,
                false,
                0,
                32,
                1024 * 1024,
                TimeProvider.System, MqttProtocolVersion.V500);
            MqttZeroSessionState sender =
                broker.CreateSessionState("background-sender");
            MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                new ReadOnlySequence<byte>("failure/topic"u8.ToArray()),
                ReadOnlySequence<byte>.Empty,
                new ReadOnlySequence<byte>([1]),
                MqttQualityOfServiceLevel.AtLeastOnce,
                false,
                null,
                null);
            lease.PacketIdentifier = 7;
            try
            {
                await broker.RoutePublishLeaseAsync(
                    sender,
                    senderConnection,
                    lease,
                    TestContext.Current.CancellationToken);
            }
            finally
            {
                lease.Release();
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
                (ConcurrentDictionary<string, MqttZeroSessionState>)
                    sessionsField.GetValue(broker)!;
            sessions[session.ClientId] = session;
        }

        private static async Task WaitUntilAsync(
            Func<bool> predicate,
            CancellationToken cancellationToken)
        {
            using CancellationTokenSource timeout =
                CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            while (!predicate())
            {
                await Task.Delay(
                    TimeSpan.FromMilliseconds(10),
                    timeout.Token);
            }
        }

        private static async Task WaitForConnectedClientCountAsync(
            MqttZeroBroker broker,
            int expected,
            CancellationToken cancellationToken)
        {
            for (int attempt = 0; attempt < 40; attempt++)
            {
                if (broker.ConnectedClientCount == expected)
                {
                    return;
                }

                await Task.Delay(
                    TimeSpan.FromMilliseconds(50),
                    cancellationToken);
            }

            throw new TimeoutException(
                $"Connected client count did not reach {expected}.");
        }
    }
}
