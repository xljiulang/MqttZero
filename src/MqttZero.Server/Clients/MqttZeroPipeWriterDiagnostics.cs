using System.Diagnostics;
using System.IO.Pipelines;

namespace MqttZero.Server.Clients;

/// <summary>
/// 在诊断模式下记录连接目标写入器的 Span 和 Flush 行为。
/// </summary>
internal sealed class MqttZeroPipeWriterDiagnostics : PipeWriter
{
    private readonly PipeWriter _inner;
    private long _advanceCount;
    private long _advancedBytes;
    private long _flushCount;
    private long _flushTicks;
    private long _getMemoryCount;
    private long _getSpanCount;
    private long _maximumRequestedBytes;
    private long _maximumReturnedBytes;
    private long _maximumWriteAsyncBytes;
    private long _writeAsyncCount;
    private long _zeroHintCount;

    /// <summary>
    /// 初始化诊断写入器。
    /// </summary>
    /// <param name="inner">目标写入器。</param>
    internal MqttZeroPipeWriterDiagnostics(PipeWriter inner)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
    }

    /// <inheritdoc/>
    public override void Advance(int bytes)
    {
        Interlocked.Increment(ref _advanceCount);
        Interlocked.Add(ref _advancedBytes, bytes);
        _inner.Advance(bytes);
    }

    /// <inheritdoc/>
    public override void CancelPendingFlush()
    {
        _inner.CancelPendingFlush();
    }

    /// <inheritdoc/>
    public override void Complete(Exception? exception = null)
    {
        _inner.Complete(exception);
    }

    /// <inheritdoc/>
    public override ValueTask CompleteAsync(
        Exception? exception = null)
    {
        return _inner.CompleteAsync(exception);
    }

    /// <inheritdoc/>
    public override async ValueTask<FlushResult> FlushAsync(
        CancellationToken cancellationToken = default)
    {
        long started = Stopwatch.GetTimestamp();
        try
        {
            return await _inner
                .FlushAsync(cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Increment(ref _flushCount);
            Interlocked.Add(
                ref _flushTicks,
                Stopwatch.GetTimestamp() - started);
        }
    }

    /// <inheritdoc/>
    public override Memory<byte> GetMemory(int sizeHint = 0)
    {
        Interlocked.Increment(ref _getMemoryCount);
        RecordHint(sizeHint);
        Memory<byte> memory = _inner.GetMemory(sizeHint);
        RecordReturned(memory.Length);
        return memory;
    }

    /// <inheritdoc/>
    public override Span<byte> GetSpan(int sizeHint = 0)
    {
        Interlocked.Increment(ref _getSpanCount);
        RecordHint(sizeHint);
        Span<byte> span = _inner.GetSpan(sizeHint);
        RecordReturned(span.Length);
        return span;
    }

    /// <inheritdoc/>
    public override async ValueTask<FlushResult> WriteAsync(
        ReadOnlyMemory<byte> source,
        CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _writeAsyncCount);
        RecordMaximum(
            ref _maximumWriteAsyncBytes,
            source.Length);
        return await _inner
            .WriteAsync(source, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// 获取当前诊断快照。
    /// </summary>
    /// <returns>诊断快照。</returns>
    internal MqttZeroPipeWriterDiagnosticsSnapshot GetSnapshot()
    {
        long flushCount = Interlocked.Read(ref _flushCount);
        long flushTicks = Interlocked.Read(ref _flushTicks);
        return new MqttZeroPipeWriterDiagnosticsSnapshot(
            GetSpanCount: Interlocked.Read(ref _getSpanCount),
            GetMemoryCount: Interlocked.Read(ref _getMemoryCount),
            ZeroHintCount: Interlocked.Read(ref _zeroHintCount),
            MaximumRequestedBytes:
                Interlocked.Read(ref _maximumRequestedBytes),
            MaximumReturnedBytes:
                Interlocked.Read(ref _maximumReturnedBytes),
            AdvanceCount: Interlocked.Read(ref _advanceCount),
            AdvancedBytes: Interlocked.Read(ref _advancedBytes),
            WriteAsyncCount:
                Interlocked.Read(ref _writeAsyncCount),
            MaximumWriteAsyncBytes:
                Interlocked.Read(ref _maximumWriteAsyncBytes),
            FlushCount: flushCount,
            FlushTicks: flushTicks);
    }

    private void RecordHint(int sizeHint)
    {
        if (sizeHint <= 0)
        {
            Interlocked.Increment(ref _zeroHintCount);
            return;
        }

        RecordMaximum(ref _maximumRequestedBytes, sizeHint);
    }

    private void RecordReturned(int length)
    {
        RecordMaximum(ref _maximumReturnedBytes, length);
    }

    private static void RecordMaximum(ref long target, long value)
    {
        long current = Volatile.Read(ref target);
        while (value > current)
        {
            long observed = Interlocked.CompareExchange(
                ref target,
                value,
                current);
            if (observed == current)
            {
                return;
            }

            current = observed;
        }
    }
}

/// <summary>
/// 单连接目标写入器诊断快照。
/// </summary>
internal sealed record MqttZeroPipeWriterDiagnosticsSnapshot(
    long GetSpanCount,
    long GetMemoryCount,
    long ZeroHintCount,
    long MaximumRequestedBytes,
    long MaximumReturnedBytes,
    long AdvanceCount,
    long AdvancedBytes,
    long WriteAsyncCount,
    long MaximumWriteAsyncBytes,
    long FlushCount,
    long FlushTicks);
