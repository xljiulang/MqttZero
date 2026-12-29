using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Memory;
using System.Buffers;
using System.IO.Pipelines;

namespace MqttZero.Benchmarks;

/// <summary>
/// Compares PUBLISH Writer layouts against in-process Kestrel-style pipes.
/// </summary>
[MemoryDiagnoser]
[ThreadingDiagnoser]
[InProcess]
[WarmupCount(10)]
[IterationCount(15)]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class PublishPipeWriterLayoutBenchmarks : IDisposable
{
    private const int Packet64KiB = 64 * 1024;
    private const int Payload64KiB = 64 * 1024;
    private const int PipePauseWriterThreshold = 16 * 1024 * 1024;
    private const int PipeResumeWriterThreshold = 8 * 1024 * 1024;
    private const int PipeMinimumSegmentSize = 128 * 1024;

    private static readonly byte[] Topic =
        "benchmark/payload-layout"u8.ToArray();

    private static readonly byte[] LengthProbeBuffer =
        new byte[Packet64KiB];

    private static readonly ReadOnlySequence<byte> EmptyProperties =
        ReadOnlySequence<byte>.Empty;

    private static readonly PipeOptions OutputPipeOptions = new(
        pool: MemoryPool<byte>.Shared,
        readerScheduler: PipeScheduler.ThreadPool,
        writerScheduler: PipeScheduler.Inline,
        pauseWriterThreshold: PipePauseWriterThreshold,
        resumeWriterThreshold: PipeResumeWriterThreshold,
        minimumSegmentSize: PipeMinimumSegmentSize,
        useSynchronizationContext: false);

    private MqttZeroMessageLease _lease = null!;
    private MqttZeroPublishWritePlan _plan;
    private Pipe[] _pipes = [];
    private MqttZeroScratchWriter[] _headerWriters = [];
    private Task[] _drainTasks = [];
    private Task[] _concurrentTasks = [];
    private CancellationTokenSource _lifetime = null!;

    /// <summary>
    /// Gets or sets the subscriber count.
    /// </summary>
    [Params(1, 100)]
    public int Subscribers { get; set; }

    /// <summary>
    /// Gets or sets whether the exact packet or the payload is 64 KiB.
    /// </summary>
    [Params(PublishSizeMode.Packet64KiB, PublishSizeMode.Payload64KiB)]
    public PublishSizeMode SizeMode { get; set; }

    /// <summary>
    /// Creates the PUBLISH fixture, validates all layouts and starts pipe drains.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        int payloadSize = ResolvePayloadSize(SizeMode);
        byte[] payload = GC.AllocateUninitializedArray<byte>(
            payloadSize);
        for (int index = 0; index < payload.Length; index++)
        {
            payload[index] = (byte)index;
        }

        _lease = MqttZeroMessageLease.CopyFrom(
            new ReadOnlySequence<byte>(Topic),
            EmptyProperties,
            new ReadOnlySequence<byte>(payload),
            MqttQualityOfServiceLevel.AtMostOnce,
            retain: false,
            messageExpiryInterval: null,
            subscriptionIdentifier: null);
        MqttZeroPublishView view = _lease.CreatePublishView(
            MqttQualityOfServiceLevel.AtMostOnce,
            packetIdentifier: 0,
            duplicate: false,
            retain: false,
            remainingExpiry: null,
            ReadOnlyMemory<uint>.Empty);
        _plan = MqttPublishPacketCodec.CreateWritePlan(
            view,
            MqttProtocolVersion.V500);
        byte[] referenceEncoding = EncodeToArray(Layout.SingleSpan);
        ValidateLayouts(referenceEncoding);

        _lifetime = new CancellationTokenSource();
        _pipes = new Pipe[Subscribers];
        _headerWriters = new MqttZeroScratchWriter[Subscribers];
        _drainTasks = new Task[Subscribers];
        _concurrentTasks = new Task[Subscribers];
        for (int index = 0; index < Subscribers; index++)
        {
            Pipe pipe = new(OutputPipeOptions);
            _pipes[index] = pipe;
            _headerWriters[index] = new MqttZeroScratchWriter();
            _drainTasks[index] = DrainAsync(pipe);
        }
    }

    /// <summary>
    /// Stops pipe drains and releases the message lease.
    /// </summary>
    [GlobalCleanup]
    public async Task Cleanup()
    {
        _lifetime.Cancel();
        try
        {
            await Task.WhenAll(_drainTasks)
                .WaitAsync(TimeSpan.FromSeconds(10))
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            _lifetime.Dispose();
            _lease.Release();
        }
    }

    /// <summary>
    /// Releases the lifetime source after benchmark cleanup.
    /// </summary>
    public void Dispose()
    {
        _lifetime?.Dispose();
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Measures sequential writes using one whole-packet span per subscriber.
    /// </summary>
    /// <returns>The benchmark operation.</returns>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Sequential")]
    public Task SequentialSingleSpan()
    {
        return RunSequentialAsync(Layout.SingleSpan);
    }

    /// <summary>
    /// Measures sequential writes using a staged header and payload spans.
    /// </summary>
    /// <returns>The benchmark operation.</returns>
    [Benchmark]
    [BenchmarkCategory("Sequential")]
    public Task SequentialHeaderThenPayload()
    {
        return RunSequentialAsync(Layout.HeaderThenPayload);
    }

    /// <summary>
    /// Measures sequential writes using the streaming encoder.
    /// </summary>
    /// <returns>The benchmark operation.</returns>
    [Benchmark]
    [BenchmarkCategory("Sequential")]
    public Task SequentialStreamingEncode()
    {
        return RunSequentialAsync(Layout.StreamingEncode);
    }

    /// <summary>
    /// Measures concurrent writes using one whole-packet span per subscriber.
    /// </summary>
    /// <returns>The benchmark operation.</returns>
    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Concurrent")]
    public Task ConcurrentSingleSpan()
    {
        return RunConcurrentAsync(Layout.SingleSpan);
    }

    /// <summary>
    /// Measures concurrent writes using a staged header and payload spans.
    /// </summary>
    /// <returns>The benchmark operation.</returns>
    [Benchmark]
    [BenchmarkCategory("Concurrent")]
    public Task ConcurrentHeaderThenPayload()
    {
        return RunConcurrentAsync(Layout.HeaderThenPayload);
    }

    /// <summary>
    /// Measures concurrent writes using the streaming encoder.
    /// </summary>
    /// <returns>The benchmark operation.</returns>
    [Benchmark]
    [BenchmarkCategory("Concurrent")]
    public Task ConcurrentStreamingEncode()
    {
        return RunConcurrentAsync(Layout.StreamingEncode);
    }

    /// <summary>
    /// Verifies that each layout emits the exact reference packet.
    /// </summary>
    private void ValidateLayouts(byte[] referenceEncoding)
    {
        byte[] headerThenPayload = EncodeToArray(
            Layout.HeaderThenPayload);
        byte[] streamingEncode = EncodeToArray(
            Layout.StreamingEncode);
        if (!referenceEncoding.AsSpan().SequenceEqual(headerThenPayload) ||
            !referenceEncoding.AsSpan().SequenceEqual(streamingEncode))
        {
            throw new InvalidOperationException(
                "The PUBLISH writer layouts produced different bytes.");
        }
    }

    private byte[] EncodeToArray(Layout layout)
    {
        ArrayBufferWriter<byte> writer = new(_plan.EncodedLength);
        MqttZeroScratchWriter headerWriter = new();
        MqttZeroPublishView view = CreateView();
        int encodedLength = Encode(
            view,
            layout,
            headerWriter,
            writer);
        if (encodedLength != _plan.EncodedLength ||
            writer.WrittenCount != _plan.EncodedLength)
        {
            throw new InvalidOperationException(
                "The PUBLISH writer layout produced an unexpected length.");
        }

        return writer.WrittenSpan.ToArray();
    }

    private async Task RunSequentialAsync(Layout layout)
    {
        for (int index = 0; index < _pipes.Length; index++)
        {
            await WriteAndFlushAsync(index, layout)
                .ConfigureAwait(false);
        }
    }

    private Task RunConcurrentAsync(Layout layout)
    {
        for (int index = 0; index < _pipes.Length; index++)
        {
            _concurrentTasks[index] = WriteAndFlushAsync(
                index,
                layout).AsTask();
        }

        return Task.WhenAll(_concurrentTasks);
    }

    private async ValueTask WriteAndFlushAsync(
        int index,
        Layout layout)
    {
        EncodeToPipe(index, layout);
        PipeWriter writer = _pipes[index].Writer;
        _ = await writer
            .FlushAsync(_lifetime.Token)
            .ConfigureAwait(false);
    }

    private void EncodeToPipe(
        int index,
        Layout layout)
    {
        MqttZeroPublishView view = CreateView();
        _ = Encode(
            view,
            layout,
            _headerWriters[index],
            _pipes[index].Writer);
    }

    private int Encode(
        in MqttZeroPublishView view,
        Layout layout,
        MqttZeroScratchWriter headerWriter,
        IBufferWriter<byte> writer)
    {
        switch (layout)
        {
            case Layout.SingleSpan:
                if (!MqttPublishPacketCodec.TryEncodeSingleSpan(
                    view,
                    MqttProtocolVersion.V500,
                    _plan,
                    headerWriter,
                    writer))
                {
                    throw new InvalidOperationException(
                        "The PipeWriter did not provide the whole PUBLISH span.");
                }

                return _plan.EncodedLength;

            case Layout.HeaderThenPayload:
                return MqttPublishPacketCodec.EncodeHeaderThenPayload(
                    view,
                    MqttProtocolVersion.V500,
                    _plan,
                    headerWriter,
                    writer);

            case Layout.StreamingEncode:
                return MqttPublishPacketCodec.EncodeStreaming(
                    view,
                    MqttProtocolVersion.V500,
                    writer,
                    _plan);

            default:
                throw new ArgumentOutOfRangeException(nameof(layout));
        }
    }

    private MqttZeroPublishView CreateView()
    {
        return _lease.CreatePublishView(
            MqttQualityOfServiceLevel.AtMostOnce,
            packetIdentifier: 0,
            duplicate: false,
            retain: false,
            remainingExpiry: null,
            ReadOnlyMemory<uint>.Empty);
    }

    private async Task DrainAsync(Pipe pipe)
    {
        try
        {
            while (true)
            {
                ReadResult result = await pipe.Reader
                    .ReadAsync(_lifetime.Token)
                    .ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;
                pipe.Reader.AdvanceTo(buffer.End);
                if (result.IsCompleted)
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException) when (
            _lifetime.IsCancellationRequested)
        {
        }
        finally
        {
            await pipe.Reader.CompleteAsync().ConfigureAwait(false);
        }
    }

    private static int ResolvePayloadSize(PublishSizeMode sizeMode)
    {
        if (sizeMode == PublishSizeMode.Payload64KiB)
        {
            return Payload64KiB;
        }

        int lower = 0;
        int upper = Packet64KiB;
        ReadOnlySequence<byte> topic = new(Topic);
        while (lower <= upper)
        {
            int payloadSize = lower + ((upper - lower) / 2);
            MqttZeroPublishView view = new(
                topic,
                EmptyProperties,
                new ReadOnlySequence<byte>(
                    LengthProbeBuffer.AsMemory(0, payloadSize)),
                MqttQualityOfServiceLevel.AtMostOnce,
                packetIdentifier: 0,
                duplicate: false,
                retain: false,
                messageExpiryInterval: null,
                subscriptionIdentifier: null,
                topicAlias: null);
            int encodedLength = MqttPublishPacketCodec.GetEncodedLength(
                view,
                MqttProtocolVersion.V500);
            if (encodedLength == Packet64KiB)
            {
                return payloadSize;
            }

            if (encodedLength < Packet64KiB)
            {
                lower = payloadSize + 1;
            }
            else
            {
                upper = payloadSize - 1;
            }
        }

        throw new InvalidOperationException(
            "Could not resolve a payload for the exact packet size.");
    }

    /// <summary>
    /// Identifies the requested 64 KiB measurement dimension.
    /// </summary>
    public enum PublishSizeMode
    {
        /// <summary>
        /// The complete MQTT PUBLISH packet is exactly 64 KiB.
        /// </summary>
        Packet64KiB,

        /// <summary>
        /// The PUBLISH payload is exactly 64 KiB.
        /// </summary>
        Payload64KiB
    }

    private enum Layout
    {
        SingleSpan,
        HeaderThenPayload,
        StreamingEncode
    }
}
