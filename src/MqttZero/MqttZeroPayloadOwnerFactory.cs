using System.Buffers;
using System.IO.Pipelines;
using MqttZero.Memory;

namespace MqttZero;

/// <summary>
/// 创建池化负载所有者的工厂。
/// </summary>
public static class MqttZeroPayloadOwnerFactory
{
    /// <summary>
    /// 在池化内存中创建单段负载。
    /// </summary>
    /// <param name="payloadSize">The number of bytes made available to the callback.</param>
    /// <param name="payloadFactory">A callback that writes the payload.</param>
    /// <returns>A payload owner that must be disposed after use.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="payloadSize"/> is negative.</exception>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="payloadFactory"/> is null.</exception>
    public static MqttZeroPayloadOwner CreateSingleSegment(
        int payloadSize,
        Action<Memory<byte>> payloadFactory)
    {
        return CreateSingleSegment(
            payloadSize,
            payloadFactory,
            ArrayPool<byte>.Shared);
    }

    /// <summary>
    /// 使用指定数组池创建单段负载。
    /// </summary>
    /// <param name="payloadSize">The number of bytes made available to the callback.</param>
    /// <param name="payloadFactory">A callback that writes the payload.</param>
    /// <param name="arrayPool">数组池。</param>
    /// <returns>A payload owner that must be disposed after use.</returns>
    public static MqttZeroPayloadOwner CreateSingleSegment(
        int payloadSize,
        Action<Memory<byte>> payloadFactory,
        ArrayPool<byte> arrayPool)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(payloadSize);
        ArgumentNullException.ThrowIfNull(payloadFactory);
        ArgumentNullException.ThrowIfNull(arrayPool);

        if (payloadSize == 0)
        {
            payloadFactory(Memory<byte>.Empty);
            return EmptyPayloadOwner.Instance;
        }

        byte[] buffer = arrayPool.Rent(payloadSize);
        Memory<byte> payload = buffer.AsMemory(0, payloadSize);

        try
        {
            payloadFactory(payload);
            return new SingleSegmentPayloadOwner(
                arrayPool,
                buffer,
                payload);
        }
        catch
        {
            arrayPool.Return(buffer);
            throw;
        }
    }

    /// <summary>
    /// 用可回收的管道抽象创建可能为多段的负载。
    /// </summary>
    /// <param name="payloadFactory">A callback that writes to the payload pipe.</param>
    /// <param name="cancellationToken">A token that can cancel payload construction.</param>
    /// <returns>A task that produces a payload owner.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="payloadFactory"/> is null.</exception>
    public static async ValueTask<MqttZeroPayloadOwner> CreateMultiSegmentAsync(
        Func<PipeWriter, ValueTask> payloadFactory,
        CancellationToken cancellationToken = default)
    {
        return await CreateMultiSegmentAsync(
            payloadFactory,
            ArrayPool<byte>.Shared,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 用指定数组池创建可能为多段的负载。
    /// </summary>
    /// <param name="payloadFactory">A callback that writes to the payload pipe.</param>
    /// <param name="arrayPool">数组池。</param>
    /// <param name="cancellationToken">A token that can cancel payload construction.</param>
    /// <returns>A task that produces a payload owner.</returns>
    public static async ValueTask<MqttZeroPayloadOwner> CreateMultiSegmentAsync(
        Func<PipeWriter, ValueTask> payloadFactory,
        ArrayPool<byte> arrayPool,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payloadFactory);
        ArgumentNullException.ThrowIfNull(arrayPool);

        Pipe pipe = new(new PipeOptions(
            pool: new MqttZeroArrayPoolMemoryPool(arrayPool),
            useSynchronizationContext: false,
            pauseWriterThreshold: -1,
            resumeWriterThreshold: -1));

        try
        {
            await payloadFactory(pipe.Writer).ConfigureAwait(false);
            await pipe.Writer.CompleteAsync().ConfigureAwait(false);

            ReadResult result = await pipe.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            while (!result.IsCompleted)
            {
                pipe.Reader.AdvanceTo(result.Buffer.Start, result.Buffer.Start);
                result = await pipe.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            }

            return new MultipleSegmentPayloadOwner(pipe, result.Buffer);
        }
        catch
        {
            await pipe.Reader.CompleteAsync().ConfigureAwait(false);
            await pipe.Writer.CompleteAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// 空负载持有者。
    /// </summary>
    private sealed class EmptyPayloadOwner : MqttZeroPayloadOwner
    {
        /// <summary>
        /// 获取共享的空负载实例。
        /// </summary>
        public static EmptyPayloadOwner Instance { get; } = new();

        /// <summary>
        /// 获取空负载序列。
        /// </summary>
        public override ReadOnlySequence<byte> Payload
        {
            get
            {
                return ReadOnlySequence<byte>.Empty;
            }
        }
    }

    /// <summary>
    /// 单段负载持有者。
    /// </summary>
    private sealed class SingleSegmentPayloadOwner : MqttZeroPayloadOwner
    {
        private readonly ArrayPool<byte> _arrayPool;
        private readonly byte[] _buffer;

        /// <summary>
        /// 初始化 SingleSegmentPayloadOwner 的新实例。
        /// </summary>
        /// <param name="arrayPool">数组池。</param>
        /// <param name="buffer">缓冲区。</param>
        /// <param name="payload">负载。</param>
        public SingleSegmentPayloadOwner(
            ArrayPool<byte> arrayPool,
            byte[] buffer,
            Memory<byte> payload)
        {
            _arrayPool = arrayPool;
            _buffer = buffer;
            Payload = new ReadOnlySequence<byte>(payload);
        }

        /// <summary>
        /// 负载。
        /// </summary>
        public override ReadOnlySequence<byte> Payload { get; }

        /// <summary>
        /// 释放。
        /// </summary>
        /// <returns>表示异步操作的任务。</returns>
        protected override ValueTask DisposeAsyncCore()
        {
            _arrayPool.Return(_buffer);
            return base.DisposeAsyncCore();
        }
    }

    /// <summary>
    /// 多段负载持有者。
    /// </summary>
    private sealed class MultipleSegmentPayloadOwner : MqttZeroPayloadOwner
    {
        private readonly Pipe _pipe;

        /// <summary>
        /// 初始化 MultipleSegmentPayloadOwner 的新实例。
        /// </summary>
        /// <param name="pipe">承载负载的管道。</param>
        /// <param name="payload">负载。</param>
        public MultipleSegmentPayloadOwner(Pipe pipe, ReadOnlySequence<byte> payload)
        {
            _pipe = pipe;
            Payload = payload;
        }

        /// <summary>
        /// 负载。
        /// </summary>
        public override ReadOnlySequence<byte> Payload { get; }

        /// <summary>
        /// 释放。
        /// </summary>
        /// <returns>表示异步操作的任务。</returns>
        protected override async ValueTask DisposeAsyncCore()
        {
            await _pipe.Reader.CompleteAsync().ConfigureAwait(false);
            await base.DisposeAsyncCore().ConfigureAwait(false);
        }
    }
}

