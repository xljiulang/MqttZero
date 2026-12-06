using MqttZero.Server.Clients;
using System.Buffers;
using System.IO.Pipelines;

namespace MqttZero.Tests.Broker;

public sealed class PipeWriterDiagnosticsTests
{
    [Fact]
    public async Task CapturesSpanRequestsAdvancesAndFlushes()
    {
        CapturingPipeWriter inner = new();
        MqttZeroPipeWriterDiagnostics diagnostics = new(inner);

        Span<byte> fullPacket = diagnostics.GetSpan(16 * 1024);
        diagnostics.Advance(16 * 1024);
        await diagnostics.FlushAsync(TestContext.Current.CancellationToken);

        MqttZeroPipeWriterDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(1, snapshot.GetSpanCount);
        Assert.Equal(0, snapshot.ZeroHintCount);
        Assert.Equal(16 * 1024, snapshot.MaximumRequestedBytes);
        Assert.True(snapshot.MaximumReturnedBytes >= 16 * 1024);
        Assert.Equal(1, snapshot.AdvanceCount);
        Assert.Equal(16 * 1024, snapshot.AdvancedBytes);
        Assert.Equal(1, snapshot.FlushCount);
    }

    [Fact]
    public async Task CountsZeroHintWritesSeparately()
    {
        CapturingPipeWriter inner = new();
        MqttZeroPipeWriterDiagnostics diagnostics = new(inner);

        _ = diagnostics.GetSpan();
        diagnostics.Advance(32);
        await diagnostics.WriteAsync(
            new byte[4096],
            TestContext.Current.CancellationToken);

        MqttZeroPipeWriterDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(1, snapshot.ZeroHintCount);
        Assert.Equal(1, snapshot.WriteAsyncCount);
        Assert.Equal(4096, snapshot.MaximumWriteAsyncBytes);
    }

    private sealed class CapturingPipeWriter : PipeWriter
    {
        private readonly ArrayBufferWriter<byte> _buffer = new(
            64 * 1024);

        public override void Advance(int bytes)
        {
            _buffer.Advance(bytes);
        }

        public override void CancelPendingFlush()
        {
        }

        public override void Complete(Exception? exception = null)
        {
        }

        public override ValueTask CompleteAsync(
            Exception? exception = null)
        {
            return ValueTask.CompletedTask;
        }

        public override ValueTask<FlushResult> FlushAsync(
            CancellationToken cancellationToken = default)
        {
            return ValueTask.FromResult(new FlushResult(false, false));
        }

        public override Memory<byte> GetMemory(int sizeHint = 0)
        {
            return _buffer.GetMemory(sizeHint);
        }

        public override Span<byte> GetSpan(int sizeHint = 0)
        {
            return _buffer.GetSpan(sizeHint);
        }

        public override ValueTask<FlushResult> WriteAsync(
            ReadOnlyMemory<byte> source,
            CancellationToken cancellationToken = default)
        {
            source.Span.CopyTo(_buffer.GetSpan(source.Length));
            _buffer.Advance(source.Length);
            return ValueTask.FromResult(new FlushResult(false, false));
        }
    }
}
