using System.Buffers;
using System.Runtime.CompilerServices;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 管理进程级 Kestrel 尺寸桶、CPU Partition 和线程缓存。
/// </summary>
internal sealed class MqttZeroKestrelBlockBufferPool
{
    [ThreadStatic] private static MqttZeroKestrelBlockBufferPool? ThreadBufferPool;
    [ThreadStatic] private static byte[]?[]? ThreadBuffers;

    private readonly MqttZeroKestrelBlockBufferBucket[] _buckets;
    private readonly int _maxBufferSize;

    /// <summary>
    /// 初始化进程级缓冲池。
    /// </summary>
    /// <param name="layout">不可变池布局。</param>
    internal MqttZeroKestrelBlockBufferPool(
        MqttZeroKestrelPoolLayout layout)
    {
        ArgumentNullException.ThrowIfNull(layout);
        Layout = layout;
        _maxBufferSize = layout.MaxBufferSize;
        _buckets = new MqttZeroKestrelBlockBufferBucket[
            layout.BucketSizes.Length];
        for (int index = 0; index < _buckets.Length; index++)
        {
            _buckets[index] = new MqttZeroKestrelBlockBufferBucket(
                layout.BucketSizes[index],
                layout.PartitionCount);
        }
    }

    /// <summary>
    /// 获取不可变池布局。
    /// </summary>
    internal MqttZeroKestrelPoolLayout Layout { get; }

    /// <summary>
    /// 获取自建池的最大块大小。
    /// </summary>
    internal int MaxBufferSize => _maxBufferSize;

    /// <summary>
    /// 获取尺寸桶数量。
    /// </summary>
    internal int BucketCount => _buckets.Length;

    /// <summary>
    /// 获取一个用于测试的尺寸桶。
    /// </summary>
    /// <param name="index">桶索引。</param>
    /// <returns>对应的尺寸桶。</returns>
    internal MqttZeroKestrelBlockBufferBucket GetBucketForTest(int index)
    {
        return _buckets[index];
    }

    /// <summary>
    /// 租用缓冲区并记录其是否来自 Shared。
    /// </summary>
    /// <param name="requestedSize">请求的最小大小。</param>
    /// <param name="isFallback">缓冲区是否来自 Shared。</param>
    /// <returns>满足请求大小的缓冲区。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal byte[] Rent(int requestedSize, out bool isFallback)
    {
        int size = requestedSize < 0
            ? _maxBufferSize
            : requestedSize;
        if (size > _maxBufferSize)
        {
            return RentShared(size, out isFallback);
        }

        int bucketIndex = MqttZeroKestrelPoolLayout.GetBucketIndex(size);
        byte[]?[] threadBuffers = GetThreadBuffers();
        byte[]? buffer = threadBuffers[bucketIndex];
        if (buffer != null)
        {
            threadBuffers[bucketIndex] = null;
            isFallback = false;
            return buffer;
        }

        return RentCold(bucketIndex, out isFallback);
    }

    /// <summary>
    /// 获取指定请求对应的桶大小。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>对应的桶大小。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int GetBucketSize(int size)
    {
        return _buckets[MqttZeroKestrelPoolLayout.GetBucketIndex(size)]
            .BlockSize;
    }

    /// <summary>
    /// 从 CPU Partition 或 Shared 获取未命中的缓冲区。
    /// </summary>
    /// <param name="bucketIndex">尺寸桶索引。</param>
    /// <param name="isFallback">缓冲区是否来自 Shared。</param>
    /// <returns>租用的缓冲区。</returns>
    private byte[] RentCold(int bucketIndex, out bool isFallback)
    {
        MqttZeroKestrelBlockBufferBucket bucket = _buckets[bucketIndex];
        int processorId = Thread.GetCurrentProcessorId();
        if (bucket.TryRent(processorId, out byte[]? cached) && cached != null)
        {
            isFallback = false;
            return cached;
        }

        if (bucket.TryReserveOwned())
        {
            isFallback = false;
            return GC.AllocateUninitializedArray<byte>(
                bucket.BlockSize,
                pinned: true);
        }

        isFallback = true;
        return ArrayPool<byte>.Shared.Rent(bucket.BlockSize);
    }

    /// <summary>
    /// 将租用的缓冲区归还到其所属池。
    /// </summary>
    /// <param name="buffer">归还的缓冲区。</param>
    /// <param name="isFallback">缓冲区是否来自 Shared。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Return(byte[] buffer, bool isFallback)
    {
        if (buffer.Length == 0)
        {
            return;
        }

        if (isFallback)
        {
            ArrayPool<byte>.Shared.Return(buffer);
            return;
        }

        int bucketIndex =
            MqttZeroKestrelPoolLayout.GetBucketIndex(buffer.Length);
        byte[]?[] threadBuffers = GetThreadBuffers();
        if (threadBuffers[bucketIndex] == null)
        {
            threadBuffers[bucketIndex] = buffer;
            return;
        }

        ReturnCold(buffer, bucketIndex);
    }

    /// <summary>
    /// 将未命中的归还缓冲区放入 CPU Partition。
    /// </summary>
    /// <param name="buffer">归还的缓冲区。</param>
    /// <param name="bucketIndex">尺寸桶索引。</param>
    private void ReturnCold(byte[] buffer, int bucketIndex)
    {
        MqttZeroKestrelBlockBufferBucket bucket = _buckets[bucketIndex];
        if (buffer.Length != bucket.BlockSize)
        {
            return;
        }

        int processorId = Thread.GetCurrentProcessorId();
        if (bucket.TryReturn(processorId, buffer))
        {
            return;
        }

        bucket.ReleaseOwned();
    }

    /// <summary>
    /// 从 Shared 租用超出自建池能力的缓冲区。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <param name="isFallback">固定为 <see langword="true"/>。</param>
    /// <returns>Shared 缓冲区。</returns>
    private static byte[] RentShared(
        int size,
        out bool isFallback)
    {
        isFallback = true;
        return ArrayPool<byte>.Shared.Rent(size);
    }

    /// <summary>
    /// 获取当前线程按尺寸桶组织的快槽。
    /// </summary>
    /// <returns>线程本地缓冲区槽位。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private byte[]?[] GetThreadBuffers()
    {
        if (!ReferenceEquals(ThreadBufferPool, this))
        {
            ThreadBufferPool = this;
            ThreadBuffers = new byte[_buckets.Length][];
        }

        return ThreadBuffers ??
            throw new InvalidOperationException(
                "The thread-local buffer cache was not initialized.");
    }
}
