using System.Buffers;

namespace MqttZero.Memory;

/// <summary>
/// 按固定尺寸桶、CPU 分区与线程缓存管理缓冲区。
/// </summary>
internal sealed class MqttZeroMemoryPool : MemoryPool<byte>
{
    /// <summary>
    /// 进程级共享内存池。
    /// </summary>
    internal static new readonly MqttZeroMemoryPool Shared = new(MqttZeroMemoryPoolLayout.Default);

    private readonly MqttZeroMemoryPoolBucket[] _buckets;
    private readonly MqttZeroMemoryPoolLayout _layout;

    /// <summary>
    /// 初始化内存池。
    /// </summary>
    /// <param name="layout">池布局。</param>
    internal MqttZeroMemoryPool(MqttZeroMemoryPoolLayout layout)
    {
        ArgumentNullException.ThrowIfNull(layout);
        _layout = layout;
        _buckets = new MqttZeroMemoryPoolBucket[layout.BucketSizes.Length];
        for (int index = 0; index < _buckets.Length; index++)
        {
            _buckets[index] = new MqttZeroMemoryPoolBucket(
                layout.BucketSizes[index],
                layout.PartitionCount,
                layout.BlocksPerPartition);
        }
    }

    /// <summary>
    /// 获取池布局。
    /// </summary>
    internal MqttZeroMemoryPoolLayout Layout => _layout;

    /// <inheritdoc/>
    public override int MaxBufferSize => _layout.MaximumBufferSize;

    /// <summary>
    /// 获取当前租出的字节数。
    /// </summary>
    internal long RentedBytes => GetSnapshot().RentedBytes;

    /// <summary>
    /// 获取当前缓存的字节数。
    /// </summary>
    internal long CachedBytes => GetSnapshot().CachedBytes;

    /// <inheritdoc/>
    public override IMemoryOwner<byte> Rent(int size = -1)
    {
        int effectiveSize = size < 0
            ? _layout.MaximumBufferSize
            : size;
        if (effectiveSize > _layout.MaximumBufferSize)
        {
            return MemoryPool<byte>.Shared.Rent(effectiveSize);
        }

        if (TryRentCore(
                effectiveSize,
                allowOverflow: false,
                out byte[] buffer))
        {
            return new MqttZeroMemoryPoolOwner(this, buffer);
        }

        return MemoryPool<byte>.Shared.Rent(effectiveSize);
    }

    /// <summary>
    /// 从桶缓存或自建块租用缓冲区；缓存容量耗尽时继续新建。
    /// </summary>
    /// <param name="minimumLength">最小长度。</param>
    /// <param name="buffer">租用的缓冲区。</param>
    /// <returns>始终为 <see langword="true"/>。</returns>
    internal bool TryRent(int minimumLength, out byte[] buffer)
    {
        return TryRentCore(
            minimumLength,
            allowOverflow: true,
            out buffer);
    }

    /// <summary>
    /// 租用数组缓冲区；缓存容量耗尽时继续新建。
    /// </summary>
    /// <param name="minimumLength">最小长度。</param>
    /// <returns>租用的缓冲区。</returns>
    internal byte[] RentArray(int minimumLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(minimumLength);
        _ = TryRent(minimumLength, out byte[] buffer);
        return buffer;
    }

    /// <summary>
    /// 归还缓冲区。
    /// </summary>
    /// <param name="buffer">归还的缓冲区。</param>
    internal void Return(byte[] buffer)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        if (buffer.Length == 0)
        {
            return;
        }

        if (buffer.Length > _layout.MaximumBufferSize)
        {
            ArrayPool<byte>.Shared.Return(buffer);
            return;
        }

        int bucketIndex = _layout.GetBucketIndex(buffer.Length);
        MqttZeroMemoryPoolBucket bucket = _buckets[bucketIndex];
        if (buffer.Length != bucket.BlockSize)
        {
            return;
        }

        if (bucket.TryReturn(Thread.GetCurrentProcessorId(), buffer))
        {
            return;
        }

        bucket.ReleaseOwned();
    }

    /// <summary>
    /// 获取内存池快照。
    /// </summary>
    /// <returns>租出、缓存与提交字节快照。</returns>
    internal MqttZeroMemoryPoolSnapshot GetSnapshot()
    {
        MqttZeroMemoryPoolBucketSnapshot[] buckets =
            new MqttZeroMemoryPoolBucketSnapshot[_buckets.Length];
        long cachedBytes = 0;
        long committedBytes = 0;
        for (int index = 0; index < buckets.Length; index++)
        {
            MqttZeroMemoryPoolBucket bucket = _buckets[index];
            int count = bucket.CachedCount;
            long bytes = (long)count * bucket.BlockSize;
            cachedBytes += bytes;
            committedBytes +=
                (long)bucket.OwnedCount * bucket.BlockSize;
            buckets[index] = new MqttZeroMemoryPoolBucketSnapshot(
                bucket.BlockSize,
                count,
                bytes);
        }

        long rentedBytes = committedBytes - cachedBytes;
        return new MqttZeroMemoryPoolSnapshot(
            rentedBytes,
            cachedBytes,
            committedBytes,
            buckets);
    }

    /// <summary>
    /// 获取一个用于测试的尺寸桶。
    /// </summary>
    /// <param name="index">桶索引。</param>
    /// <returns>对应的尺寸桶。</returns>
    internal MqttZeroMemoryPoolBucket GetBucketForTest(int index)
    {
        return _buckets[index];
    }

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
    }

    /// <summary>
    /// 从桶缓存或新建块中租用缓冲区。
    /// </summary>
    /// <param name="size">请求长度。</param>
    /// <param name="allowOverflow">缓存容量耗尽时是否继续新建。</param>
    /// <param name="buffer">租用的缓冲区。</param>
    /// <returns>成功租用时为 <see langword="true"/>。</returns>
    private bool TryRentCore(
        int size,
        bool allowOverflow,
        out byte[] buffer)
    {
        if (size > _layout.MaximumBufferSize)
        {
            buffer = ArrayPool<byte>.Shared.Rent(Math.Max(size, 1));
            return true;
        }

        int bucketIndex = _layout.GetBucketIndex(size);
        MqttZeroMemoryPoolBucket bucket = _buckets[bucketIndex];
        if (bucket.TryRent(
                Thread.GetCurrentProcessorId(),
                out byte[]? cached) &&
            cached != null)
        {
            buffer = cached;
            return true;
        }

        if (allowOverflow)
        {
            bucket.ReserveOwnedUnbounded();
        }
        else if (!bucket.TryReserveOwned())
        {
            buffer = [];
            return false;
        }

        buffer = GC.AllocateUninitializedArray<byte>(
            bucket.BlockSize,
            _layout.Pinned);
        return true;
    }

}
