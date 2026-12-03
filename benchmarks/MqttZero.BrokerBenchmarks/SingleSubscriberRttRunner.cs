using MqttZero.Protocol;
using MqttZero.Server;
using MqttZero.Server.Broker;
using MqttZero.Server.Clients;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Net;

namespace MqttZero.BrokerBenchmarks;

internal static class SingleSubscriberRttRunner
{
    private const string Topic = "rtt/single";

    public static async ValueTask<SingleSubscriberRttResult> RunAsync(
        SingleSubscriberRttOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        if (options.Timeout == default)
        {
            return await RunCoreAsync(options, cancellationToken);
        }

        using CancellationTokenSource timeout =
            CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken);
        timeout.CancelAfter(options.Timeout);
        try
        {
            return await RunCoreAsync(options, timeout.Token);
        }
        catch (OperationCanceledException)
            when (!cancellationToken.IsCancellationRequested)
        {
            return new SingleSubscriberRttResult(
                options.PayloadBytes,
                options.WarmupMessages,
                options.MeasuredMessages,
                ReceivedPublishes: 0,
                Complete: false,
                MissingMessages: 0,
                DuplicateMessages: 0,
                SequenceRegressions: 0,
                AverageLatencyMicroseconds: 0,
                LatencyP50Microseconds: 0,
                LatencyP95Microseconds: 0,
                LatencyP99Microseconds: 0,
                AllocatedBytes: 0,
                FailureReason:
                    "The in-memory RTT run exceeded its timeout.");
        }
    }

    private static async ValueTask<SingleSubscriberRttResult> RunCoreAsync(
        SingleSubscriberRttOptions options,
        CancellationToken cancellationToken)
    {
        MqttZeroOptions brokerOptions = new()
        {
            EventLoopShardCount = options.EventLoopShardCount
        };
        await using MqttZeroBroker broker = MqttZeroBroker.Create(
            brokerOptions,
            TimeProvider.System);
        await broker.StartAsync(cancellationToken);
        await using InMemoryConnection subscriber =
            await InMemoryConnection.ConnectAsync(
                broker,
                "rtt-subscriber",
                cancellationToken);
        await subscriber.SubscribeAsync(
            Topic,
            MqttQualityOfServiceLevel.AtMostOnce,
            cancellationToken);
        await using InMemoryConnection publisher =
            await InMemoryConnection.ConnectAsync(
                broker,
                "rtt-publisher",
                cancellationToken);

        int totalMessages =
            options.WarmupMessages +
            options.MeasuredMessages;
        using SubscriberDrain drain = new(
            subscriber,
            totalMessages,
            cancellationToken);
        Task drainTask = drain.RunAsync();
        byte[] payload = new byte[options.PayloadBytes];
        MqttPublishPacket publish = new()
        {
            TopicName = new ReadOnlySequence<byte>(
                System.Text.Encoding.UTF8.GetBytes(Topic)),
            Payload = new ReadOnlySequence<byte>(payload),
            QualityOfServiceLevel =
                MqttQualityOfServiceLevel.AtLeastOnce
        };

        for (int index = 0;
            index < options.WarmupMessages;
            index++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await PublishAndWaitAsync(
                publisher,
                publish,
                payload,
                index,
                cancellationToken);
        }

        double[] latencies =
            new double[options.MeasuredMessages];
        long allocatedBefore =
            GC.GetTotalAllocatedBytes(precise: false);
        for (int index = 0;
            index < options.MeasuredMessages;
            index++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            long messageStarted = Stopwatch.GetTimestamp();
            await PublishAndWaitAsync(
                publisher,
                publish,
                payload,
                options.WarmupMessages + index,
                cancellationToken);
            latencies[index] =
                Stopwatch.GetElapsedTime(messageStarted).TotalMicroseconds;
            if ((index + 1) % 1000 == 0)
            {
                Console.Error.WriteLine(
                    FormattableString.Invariant(
                        $"rtt measured={index + 1}/{options.MeasuredMessages}"));
            }

            if ((index + 1) % 8 == 0)
            {
                await Task.Yield();
            }
        }

        await drainTask;
        long allocatedBytes = Math.Max(
            0,
            GC.GetTotalAllocatedBytes(precise: false) -
            allocatedBefore);
        drain.Validate();
        Array.Sort(latencies);
        return new SingleSubscriberRttResult(
            options.PayloadBytes,
            options.WarmupMessages,
            options.MeasuredMessages,
            Math.Max(0, drain.ReceivedMessages - options.WarmupMessages),
            drain.Complete,
            drain.MissingMessages,
            drain.DuplicateMessages,
            drain.SequenceRegressions,
            latencies.Length == 0
                ? 0
                : latencies.Average(),
            PercentileMicroseconds(latencies, 0.50),
            PercentileMicroseconds(latencies, 0.95),
            PercentileMicroseconds(latencies, 0.99),
            allocatedBytes);
    }

    private static async ValueTask PublishAndWaitAsync(
        InMemoryConnection publisher,
        MqttPublishPacket publish,
        byte[] payload,
        int sequence,
        CancellationToken cancellationToken)
    {
        ushort packetIdentifier =
            checked((ushort)((sequence % ushort.MaxValue) + 1));
        publish.PacketIdentifier = packetIdentifier;
        BinaryPrimitives.WriteInt64BigEndian(
            payload.AsSpan(0, sizeof(long)),
            sequence);
        BinaryPrimitives.WriteInt64BigEndian(
            payload.AsSpan(sizeof(long), sizeof(long)),
            Stopwatch.GetTimestamp());
        await publisher.WritePacketAsync(
            publish,
            cancellationToken).ConfigureAwait(false);
        MqttPubAckPacket pubAck =
            await publisher.ReadPacketAsync<MqttPubAckPacket>(
                cancellationToken).ConfigureAwait(false);
        if (pubAck.PacketIdentifier != packetIdentifier)
        {
            throw new InvalidOperationException(
                "The in-memory PUBACK packet identifier did not match.");
        }
    }

    private static double PercentileMicroseconds(
        double[] sortedValues,
        double percentile)
    {
        if (sortedValues.Length == 0)
        {
            return 0;
        }

        int index = Math.Clamp(
            (int)Math.Ceiling(sortedValues.Length * percentile) - 1,
            0,
            sortedValues.Length - 1);
        return sortedValues[index];
    }

    private static void ReadFirstBytes(
        ReadOnlySequence<byte> sequence,
        Span<byte> destination)
    {
        int written = 0;
        foreach (ReadOnlyMemory<byte> segment in sequence)
        {
            ReadOnlySpan<byte> span = segment.Span;
            int count = Math.Min(
                span.Length,
                destination.Length - written);
            span[..count].CopyTo(destination[written..]);
            written += count;
            if (written == destination.Length)
            {
                return;
            }
        }

        throw new InvalidOperationException(
            "The in-memory delivery sequence is incomplete.");
    }

    private sealed class SubscriberDrain : IDisposable
    {
        private readonly CancellationToken _cancellationToken;
        private readonly TaskCompletionSource _completed = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly InMemoryConnection _connection;
        private readonly int _expected;
        private readonly bool[] _receivedSequences;
        private long _lastSequence = -1;

        public SubscriberDrain(
            InMemoryConnection connection,
            int expected,
            CancellationToken cancellationToken)
        {
            _connection = connection;
            _expected = expected;
            _cancellationToken = cancellationToken;
            _receivedSequences = new bool[expected];
        }

        public int ReceivedMessages { get; private set; }

        public long MissingMessages { get; private set; }

        public long DuplicateMessages { get; private set; }

        public long SequenceRegressions { get; private set; }

        public bool Complete
        {
            get
            {
                return ReceivedMessages == _expected &&
                    MissingMessages == 0 &&
                    DuplicateMessages == 0 &&
                    SequenceRegressions == 0;
            }
        }

        public async Task RunAsync()
        {
            byte[] sequenceBytes = new byte[sizeof(long)];
            try
            {
                while (ReceivedMessages < _expected)
                {
                    MqttPublishPacket publish =
                        await _connection.ReadPacketAsync<MqttPublishPacket>(
                            _cancellationToken);
                    ReadOnlySequence<byte> payload = publish.Payload;
                    if (payload.Length <
                        BenchmarkDeliveryEnvelope.HeaderLength)
                    {
                        throw new InvalidOperationException(
                            "The in-memory delivery payload is incomplete.");
                    }

                    ReadFirstBytes(payload, sequenceBytes);
                    long sequence = BinaryPrimitives.ReadInt64BigEndian(
                        sequenceBytes);
                    if (sequence < 0 || sequence >= _expected)
                    {
                        throw new InvalidOperationException(
                            "The in-memory delivery sequence is out of range.");
                    }

                    if (_receivedSequences[sequence])
                    {
                        DuplicateMessages++;
                    }
                    else
                    {
                        _receivedSequences[sequence] = true;
                    }

                    if (sequence < _lastSequence)
                    {
                        SequenceRegressions++;
                    }

                    _lastSequence = Math.Max(_lastSequence, sequence);
                    ReceivedMessages++;
                }

                MissingMessages = _receivedSequences.Count(value => !value);
                _completed.TrySetResult();
            }
            catch (Exception exception)
            {
                _completed.TrySetException(exception);
                throw;
            }
        }

        public void Validate()
        {
            if (!Complete)
            {
                throw new InvalidOperationException(
                    "The in-memory QoS1 round-trip sequence was incomplete.");
            }
        }

        public void Dispose()
        {
            _completed.TrySetCanceled(_cancellationToken);
        }
    }

    private sealed class InMemoryConnection : IAsyncDisposable
    {
        private readonly Task _acceptTask;
        private readonly CancellationTokenSource _lifetime = new();
        private readonly Pipe _toBroker = new(
            new PipeOptions(
                pauseWriterThreshold: 16 * 1024 * 1024,
                resumeWriterThreshold: 8 * 1024 * 1024));
        private readonly Pipe _fromBroker = new(
            new PipeOptions(
                pauseWriterThreshold: 16 * 1024 * 1024,
                resumeWriterThreshold: 8 * 1024 * 1024));
        private readonly ArrayBufferWriter<byte> _writeBuffer = new();

        private InMemoryConnection(MqttZeroBroker broker, string clientId)
        {
            MqttZeroTransportConnection transport = new()
            {
                Input = _toBroker.Reader,
                Output = _fromBroker.Writer,
                RemoteEndPoint = new IPEndPoint(IPAddress.Loopback, 0)
            };
            _acceptTask = broker.AcceptConnectionAsync(
                transport,
                _lifetime.Token).AsTask();
            ClientId = clientId;
        }

        public string ClientId { get; }

        public static async ValueTask<InMemoryConnection> ConnectAsync(
            MqttZeroBroker broker,
            string clientId,
            CancellationToken cancellationToken)
        {
            InMemoryConnection connection = new(broker, clientId);
            try
            {
                await connection.WritePacketAsync(
                    new MqttConnectPacket
                    {
                        ClientId = new ReadOnlySequence<byte>(
                            System.Text.Encoding.UTF8.GetBytes(clientId)),
                        CleanStart = true
                    },
                    cancellationToken);
                _ = await connection.ReadPacketAsync<MqttConnAckPacket>(
                    cancellationToken);
                return connection;
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }
        }

        public async ValueTask SubscribeAsync(
            string topic,
            MqttQualityOfServiceLevel qos,
            CancellationToken cancellationToken)
        {
            await WritePacketAsync(
                new MqttSubscribePacket
                {
                    PacketIdentifier = 1,
                    Subscriptions =
                    [
                        new MqttSubscriptionRequest
                        {
                            TopicFilter = new ReadOnlySequence<byte>(
                                System.Text.Encoding.UTF8.GetBytes(topic)),
                            QualityOfServiceLevel = qos
                        }
                    ]
                },
                cancellationToken);
            MqttSubAckPacket subAck =
                await ReadPacketAsync<MqttSubAckPacket>(
                    cancellationToken);
            bool rejected = subAck.ReasonCodes.Length == 0;
            for (int index = 0;
                index < subAck.ReasonCodes.Length;
                index++)
            {
                rejected |= subAck.ReasonCodes.Span[index] >= 0x80;
            }

            if (rejected)
            {
                throw new InvalidOperationException(
                    "The in-memory subscription was rejected.");
            }
        }

        public async ValueTask WritePacketAsync(
            MqttPacket packet,
            CancellationToken cancellationToken)
        {
            _writeBuffer.Clear();
            MqttPacketCodec.Encode(packet, MqttProtocolVersion.V500, _writeBuffer);
            await _toBroker.Writer.WriteAsync(
                _writeBuffer.WrittenMemory,
                cancellationToken);
        }

        public async ValueTask<T> ReadPacketAsync<T>(
            CancellationToken cancellationToken)
            where T : MqttPacket
        {
            while (true)
            {
                ReadResult result = await _fromBroker.Reader.ReadAsync(
                    cancellationToken);
                if (MqttPacketCodec.TryDecode(
                    result.Buffer, MqttProtocolVersion.V500,
                    out MqttPacket? packet,
                    out long consumed))
                {
                    if (packet is MqttPublishPacket publish)
                    {
                        publish.Payload = new ReadOnlySequence<byte>(
                            publish.Payload.ToArray());
                    }

                    _fromBroker.Reader.AdvanceTo(
                        result.Buffer.GetPosition(consumed));
                    return packet is T expected
                        ? expected
                        : throw new InvalidOperationException(
                            $"Expected {typeof(T).Name}, got {packet?.GetType().Name}.");
                }

                _fromBroker.Reader.AdvanceTo(
                    result.Buffer.Start,
                    result.Buffer.End);
                if (result.IsCompleted)
                {
                    throw new EndOfStreamException();
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            _lifetime.Cancel();
            await _toBroker.Writer.CompleteAsync();
            try
            {
                await _acceptTask;
            }
            catch (OperationCanceledException)
            {
            }
            finally
            {
                await _fromBroker.Reader.CompleteAsync();
                _lifetime.Dispose();
            }
        }
    }
}
