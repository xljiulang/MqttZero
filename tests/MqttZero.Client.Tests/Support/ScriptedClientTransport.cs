using MqttZero.Protocol;
using MqttZero.Client.Transport;
using System.Buffers;
using System.IO.Pipelines;

namespace MqttZero.Client.Tests.Support;

internal sealed class ScriptedClientTransport : IMqttZeroClientTransport
{
    private readonly object _gate = new();
    private Pipe? _inbound;
    private Pipe? _outbound;
    private int _connectionCount;

    public int ConnectionCount
    {
        get
        {
            lock (_gate)
            {
                return _connectionCount;
            }
        }
    }

    public ValueTask<IDuplexPipe> ConnectAsync(
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken)
    {
        Pipe inbound = new();
        Pipe outbound = new();
        lock (_gate)
        {
            _inbound = inbound;
            _outbound = outbound;
            _connectionCount++;
        }

        return ValueTask.FromResult<IDuplexPipe>(
            new ScriptedPipe(inbound.Reader, outbound.Writer));
    }

    public async ValueTask SendAsync(
        MqttPacket packet,
        MqttProtocolVersion version,
        CancellationToken cancellationToken)
    {
        Pipe inbound = GetCurrent(_inbound, "inbound");
        MqttPacketCodec.Encode(packet, version, inbound.Writer);
        await inbound.Writer.FlushAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask SendRawAsync(
        ReadOnlyMemory<byte> bytes,
        CancellationToken cancellationToken)
    {
        Pipe inbound = GetCurrent(_inbound, "inbound");
        await inbound.Writer.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<MqttPacket> ReadAsync(
        MqttProtocolVersion version,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        ReadOnlyMemory<byte> bytes = await ReadRawAsync(
            timeout,
            cancellationToken).ConfigureAwait(false);
        if (!MqttPacketCodec.TryDecode(
                new ReadOnlySequence<byte>(bytes),
                version,
                out MqttPacket? packet,
                out _))
        {
            throw new InvalidOperationException(
                "The scripted decoder rejected a complete packet.");
        }

        return packet ?? throw new InvalidOperationException(
            "The scripted decoder produced a null packet.");
    }

    public async ValueTask<ReadOnlyMemory<byte>> ReadRawAsync(
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        long deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
        while (true)
        {
            Pipe? outbound;
            lock (_gate)
            {
                outbound = _outbound;
            }

            if (outbound == null)
            {
                await Task.Delay(10, cancellationToken).ConfigureAwait(false);
                continue;
            }

            long remainingMilliseconds = deadline - Environment.TickCount64;
            if (remainingMilliseconds <= 0)
            {
                throw new TimeoutException("The scripted transport did not produce a packet in time.");
            }

            using CancellationTokenSource timeoutSource =
                CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutSource.CancelAfter(TimeSpan.FromMilliseconds(remainingMilliseconds));
            ReadResult result;
            try
            {
                result = await outbound.Reader
                    .ReadAsync(timeoutSource.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    "The scripted transport did not produce a packet in time.");
            }

            ReadOnlySequence<byte> buffer = result.Buffer;
            if (MqttPacketCodec.TryGetPacketLength(
                    buffer,
                    out long packetLength,
                    out bool complete) &&
                complete)
            {
                ReadOnlyMemory<byte> bytes = buffer
                    .Slice(0, packetLength)
                    .ToArray();
                outbound.Reader.AdvanceTo(
                    buffer.GetPosition(packetLength),
                    buffer.End);
                return bytes;
            }

            outbound.Reader.AdvanceTo(buffer.Start, buffer.End);
            if (result.IsCompleted)
            {
                throw new InvalidOperationException(
                    "The scripted connection closed before the expected packet.");
            }
        }
    }

    public void Abort()
    {
        Pipe? inbound;
        Pipe? outbound;
        lock (_gate)
        {
            inbound = _inbound;
            outbound = _outbound;
            _inbound = null;
            _outbound = null;
        }

        inbound?.Writer.Complete();
        outbound?.Reader.CancelPendingRead();
    }

    private static Pipe GetCurrent(Pipe? pipe, string name)
    {
        return pipe ?? throw new InvalidOperationException(
            $"The scripted transport has no {name} pipe.");
    }

    private sealed class ScriptedPipe : IDuplexPipe
    {
        public ScriptedPipe(PipeReader input, PipeWriter output)
        {
            Input = input;
            Output = output;
        }

        public PipeReader Input { get; }

        public PipeWriter Output { get; }
    }
}
