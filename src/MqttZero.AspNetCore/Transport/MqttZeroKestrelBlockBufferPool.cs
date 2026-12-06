using System.Buffers;
using System.Runtime.CompilerServices;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 管理进程级 Kestrel 尺寸桶、CPU Partition 和线程缓存。
/// </summary>
internal sealed class MqttZeroKestrelBlockBufferPool
{
    [ThreadStatic] private static byte[]?[]? ThreadBuffers;

    /// <summary>
    /// 获取进程级唯一的固定布局缓冲池。
    /// </summary>
    internal static readonly MqttZeroKestrelBlockBufferPool Shared = new();

    private readonly MqttZeroKestrelBlockBufferBucket[] _buckets;

    /// <summary>
    /// 初始化固定布局缓冲池。
    /// </summary>
    private MqttZeroKestrelBlockBufferPool()
    {
        _buckets = new MqttZeroKestrelBlockBufferBucket[
            MqttZeroKestrelBlockSizeMap.BucketSizes.Length];
        for (int index = 0; index < _buckets.Length; index++)
        {
            _buckets[index] = new MqttZeroKestrelBlockBufferBucket(
                MqttZeroKestrelBlockSizeMap.BucketSizes[index],
                MqttZeroKestrelPoolLayout.PartitionCount);
        }
    }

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
    /// 尝试只从自建 bucket 租用缓冲区。
    /// </summary>
    /// <param name="size">非负的请求最小大小。</param>
    /// <param name="buffer">租用的自建缓冲区。</param>
    /// <returns>成功租用自建桶缓冲区时为 <see langword="true"/>。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryRent(int size, out byte[] buffer)
    {
        if (size > MqttZeroKestrelBlockSizeMap.MaximumBufferSize)
        {
            buffer = [];
            return false;
        }

        int bucketIndex = MqttZeroKestrelBlockSizeMap.GetBucketIndex(size);
        byte[]?[] threadBuffers = GetThreadBuffers();
        byte[]? cached = threadBuffers[bucketIndex];
        if (cached != null)
        {
            threadBuffers[bucketIndex] = null;
            buffer = cached;
            return true;
        }

        return RentCold(bucketIndex, out buffer);
    }

    /// <summary>
    /// 从 CPU Partition 或新建所有权槽位获取未命中的缓冲区。
    /// </summary>
    /// <param name="bucketIndex">尺寸桶索引。</param>
    /// <param name="buffer">租用的自建缓冲区。</param>
    /// <returns>容量耗尽前成功租用时为 <see langword="true"/>。</returns>
    private bool RentCold(int bucketIndex, out byte[] buffer)
    {
        MqttZeroKestrelBlockBufferBucket bucket = _buckets[bucketIndex];
        int processorId = Thread.GetCurrentProcessorId();
        if (bucket.TryRent(processorId, out byte[]? cached) && cached != null)
        {
            buffer = cached;
            return true;
        }

        if (bucket.TryReserveOwned())
        {
            buffer = GC.AllocateUninitializedArray<byte>(
                bucket.BlockSize,
                pinned: true);
            return true;
        }

        buffer = [];
        return false;
    }

    /// <summary>
    /// 将租用的缓冲区归还到其所属池。
    /// </summary>
    /// <param name="buffer">归还的自建池缓冲区。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void Return(byte[] buffer)
    {
        int bucketIndex =
            MqttZeroKestrelBlockSizeMap.GetBucketIndex(buffer.Length);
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
    /// 获取当前线程按尺寸桶组织的快槽。
    /// </summary>
    /// <returns>线程本地缓冲区槽位。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static byte[]?[] GetThreadBuffers()
    {
        byte[]?[]? buffers = ThreadBuffers;
        if (buffers == null)
        {
            buffers = new byte[
                MqttZeroKestrelBlockSizeMap.BucketSizes.Length][];
            ThreadBuffers = buffers;
        }

        return buffers;
    }
}
