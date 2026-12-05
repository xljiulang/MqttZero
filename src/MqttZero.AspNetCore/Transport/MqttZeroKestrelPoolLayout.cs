using System.Numerics;
using System.Runtime.CompilerServices;

namespace MqttZero.AspNetCore.Transport;

/// <summary>描述进程级 Kestrel 缓冲池的不可变桶布局。</summary>
internal sealed class MqttZeroKestrelPoolLayout
{
    private const int MinimumBucketLog2 = 10;
    internal const int MinimumBufferSize = 1 << MinimumBucketLog2;
    internal const int MaximumBufferSize = 2 * 1024 * 1024;
    internal const int BlocksPerPartition = 32;

    /// <summary>初始化不可变池布局。</summary>
    /// <param name="maxBufferSize">归一化后的最大块大小。</param>
    private MqttZeroKestrelPoolLayout(int maxBufferSize)
    {
        MaxBufferSize = maxBufferSize;
        PartitionCount = Math.Max(1, Environment.ProcessorCount);
        int bucketCount = 32 - BitOperations.LeadingZeroCount(
            (uint)(maxBufferSize / MinimumBufferSize));
        BucketSizes = new int[bucketCount];
        int bucketSize = MinimumBufferSize;
        long maximumCachedCapacityBytes = 0;
        for (int index = 0; index < BucketSizes.Length; index++)
        {
            BucketSizes[index] = bucketSize;
            maximumCachedCapacityBytes += (long)bucketSize *
                PartitionCount *
                BlocksPerPartition;
            bucketSize = checked(bucketSize * 2);
        }

        MaximumCachedCapacityBytes = maximumCachedCapacityBytes;
    }

    /// <summary>
    /// 获取归一化后的最大块大小。
    /// </summary>
    internal int MaxBufferSize { get; }

    /// <summary>
    /// 获取固定的 CPU Partition 数。
    /// </summary>
    internal int PartitionCount { get; }

    /// <summary>
    /// 获取从 1 KiB 到最大块大小的桶尺寸。
    /// </summary>
    internal int[] BucketSizes { get; }

    /// <summary>
    /// 获取自建池拥有的最大字节数。
    /// </summary>
    internal long MaximumCachedCapacityBytes { get; }

    /// <summary>
    /// 创建归一化后的池布局。
    /// </summary>
    /// <param name="maxBufferSize">请求的最大块大小。</param>
    /// <returns>不可变池布局。</returns>
    internal static MqttZeroKestrelPoolLayout Create(int maxBufferSize)
    {
        return new MqttZeroKestrelPoolLayout(
            NormalizeMaxBufferSize(maxBufferSize));
    }

    /// <summary>
    /// 归一化请求的最大块大小。
    /// </summary>
    /// <param name="maxBufferSize">请求的最大块大小。</param>
    /// <returns>归一化后的 2 的幂大小。</returns>
    internal static int NormalizeMaxBufferSize(int maxBufferSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBufferSize);
        if (maxBufferSize > MaximumBufferSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxBufferSize),
                maxBufferSize,
                "MaxBufferSizeBytes must not exceed 2097152 bytes.");
        }

        uint rounded = BitOperations.RoundUpToPowerOf2((uint)maxBufferSize);
        return Math.Max(MinimumBufferSize, checked((int)rounded));
    }

    /// <summary>
    /// 获取能够容纳请求大小的最小桶索引。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>桶索引。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int GetBucketIndex(int size)
    {
        if (size <= MinimumBufferSize)
        {
            return 0;
        }

        return BitOperations.Log2((uint)(size - 1)) -
            (MinimumBucketLog2 - 1);
    }
}
