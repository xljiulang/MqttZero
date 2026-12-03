using MqttZero.Client.Transport;
using MqttZero.Protocol;
using System.Buffers;
using System.IO.Pipelines;

namespace MqttZero.Client.Tests.Support;

internal sealed class ControlledClientTransport : IMqttZeroClientTransport
{
    private readonly object _gate = new();
    private readonly Pipe _inbound = new();
    private readonly Pipe _outbound = new();
    private readonly TaskCompletionSource _writeBlocked =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource _writeRelease =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _blockWrites;

    public bool BlockWrites
    {
        get
        {
            lock (_gate)
            {
                return _blockWrites;
            }
        }
        set
        {
            lock (_gate)
            {
                _blockWrites = value;
            }
        }
    }

    public ValueTask<IDuplexPipe> ConnectAsync(
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken)
    {
        return ValueTask.FromResult<IDuplexPipe>(
            new ControlledPipe(
                _inbound.Reader,
                new BlockingPipeWriter(this, _outbound.Writer)));
    }

    public async ValueTask SendAsync(
        MqttPacket packet,
        MqttProtocolVersion version,
        CancellationToken cancellationToken)
    {
        MqttPacketCodec.Encode(packet, version, _inbound.Writer);
        await _inbound.Writer.FlushAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<MqttPacket> ReadAsync(
        MqttProtocolVersion version,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeoutSource =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutSource.CancelAfter(timeout);
        while (true)
        {
            ReadResult result;
            try
            {
                result = await _outbound.Reader
                    .ReadAsync(timeoutSource.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    "The controlled transport did not produce a packet in time.");
            }

            if (MqttPacketCodec.TryDecode(
                    result.Buffer,
                    version,
                    out MqttPacket? packet,
                    out long consumed))
            {
                _outbound.Reader.AdvanceTo(
                    result.Buffer.GetPosition(consumed),
                    result.Buffer.End);
                return packet ?? throw new InvalidOperationException(
                    "The controlled decoder produced a null packet.");
            }

            _outbound.Reader.AdvanceTo(result.Buffer.Start, result.Buffer.End);
            if (result.IsCompleted)
            {
                throw new InvalidOperationException(
                    "The controlled connection closed before the expected packet.");
            }
        }
    }

    public Task WaitForBlockedWriteAsync(CancellationToken cancellationToken)
    {
        return _writeBlocked.Task.WaitAsync(cancellationToken);
    }

    public void ReleaseBlockedWrite()
    {
        lock (_gate)
        {
            _writeRelease.TrySetResult();
            _writeRelease = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }

    public void AbortInput()
    {
        _inbound.Writer.Complete();
    }

    private async ValueTask<FlushResult> FlushAsync(
        PipeWriter inner,
        CancellationToken cancellationToken)
    {
        bool block;
        Task release;
        lock (_gate)
        {
            block = _blockWrites;
            release = _writeRelease.Task;
        }

        if (block)
        {
            _writeBlocked.TrySetResult();
            await release.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        return await inner.FlushAsync(cancellationToken).ConfigureAwait(false);
    }

    private sealed class BlockingPipeWriter(
        ControlledClientTransport owner,
        PipeWriter inner) : PipeWriter
    {
        public override bool CanGetUnflushedBytes
        {
            get
            {
                return inner.CanGetUnflushedBytes;
            }
        }

        public override long UnflushedBytes
        {
            get
            {
                return inner.UnflushedBytes;
            }
        }

        public override void Advance(int bytes)
        {
            inner.Advance(bytes);
        }

        public override void CancelPendingFlush()
        {
            inner.CancelPendingFlush();
        }

        public override void Complete(Exception? exception = null)
        {
            inner.Complete(exception);
        }

        public override ValueTask CompleteAsync(Exception? exception = null)
        {
            return inner.CompleteAsync(exception);
        }

        public override ValueTask<FlushResult> FlushAsync(
            CancellationToken cancellationToken = default)
        {
            return owner.FlushAsync(inner, cancellationToken);
        }

        public override Memory<byte> GetMemory(int sizeHint = 0)
        {
            return inner.GetMemory(sizeHint);
        }

        public override Span<byte> GetSpan(int sizeHint = 0)
        {
            return inner.GetSpan(sizeHint);
        }
    }

    private sealed class ControlledPipe(
        PipeReader input,
        PipeWriter output) : IDuplexPipe
    {
        public PipeReader Input { get; } = input;

        public PipeWriter Output { get; } = output;
    }
}
