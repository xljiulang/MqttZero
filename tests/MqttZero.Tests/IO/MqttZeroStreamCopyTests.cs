using MqttZero.IO;
using System.Buffers;
using System.IO.Pipelines;

namespace MqttZero.Tests.IO;

public sealed class MqttZeroStreamCopyTests
{
    [Fact]
    public async Task CopyToPipeWritesSourceWithoutOwningStream()
    {
        byte[] expected = new byte[40_000];
        Random.Shared.NextBytes(expected);
        TrackingReadStream source = new(expected);
        Pipe pipe = new();

        await MqttZeroStreamCopy.CopyToPipeAsync(
            source,
            pipe.Writer,
            ArrayPool<byte>.Shared,
            TestContext.Current.CancellationToken);
        await pipe.Writer.CompleteAsync();
        ReadResult result = await pipe.Reader.ReadAsync(
            TestContext.Current.CancellationToken);

        Assert.Equal(expected, result.Buffer.ToArray());
        Assert.False(source.IsDisposed);
        pipe.Reader.AdvanceTo(result.Buffer.End);
        await pipe.Reader.CompleteAsync();
    }

    [Fact]
    public async Task CopyToPipeHonorsCancellation()
    {
        BlockingReadStream source = new();
        Pipe pipe = new();
        using CancellationTokenSource cancellation = new();

        ValueTask copying = MqttZeroStreamCopy.CopyToPipeAsync(
            source,
            pipe.Writer,
            ArrayPool<byte>.Shared,
            cancellation.Token);
        await source.ReadStarted.Task.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            async () => await copying);
        await pipe.Reader.CompleteAsync();
    }

    private sealed class TrackingReadStream : MemoryStream
    {
        public TrackingReadStream(byte[] buffer)
            : base(buffer)
        {
        }

        public bool IsDisposed { get; private set; }

        protected override void Dispose(bool disposing)
        {
            IsDisposed = true;
            base.Dispose(disposing);
        }
    }

    private sealed class BlockingReadStream : Stream
    {
        public TaskCompletionSource ReadStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            throw new NotSupportedException();
        }

        public override ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken = default)
        {
            ReadStarted.TrySetResult();
            return WaitForCancellationAsync(cancellationToken);
        }

        public override long Seek(long offset, SeekOrigin origin)
        {
            throw new NotSupportedException();
        }

        public override void SetLength(long value)
        {
            throw new NotSupportedException();
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            throw new NotSupportedException();
        }

        private static async ValueTask<int> WaitForCancellationAsync(
            CancellationToken cancellationToken)
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            return 0;
        }
    }
}
