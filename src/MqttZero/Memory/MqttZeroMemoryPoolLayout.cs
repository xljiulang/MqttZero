namespace MqttZero.Memory;

/// <summary>
/// 描述一组固定尺寸桶、CPU 分区与缓存容量。
/// </summary>
internal sealed class MqttZeroMemoryPoolLayout
{
    /// <summary>
    /// 初始化内存池布局。
    /// </summary>
    /// <param name="bucketSizes">按升序排列的桶尺寸。</param>
    /// <param name="blocksPerPartition">每个分区缓存的块数。</param>
    /// <param name="partitionCount">CPU 分区数。</param>
    /// <param name="pinned">自建块是否固定内存。</param>
    private MqttZeroMemoryPoolLayout(
        int[] bucketSizes,
        int blocksPerPartition,
        int partitionCount,
        bool pinned)
    {
        ArgumentNullException.ThrowIfNull(bucketSizes);
        ArgumentOutOfRangeException.ThrowIfZero(bucketSizes.Length);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blocksPerPartition);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        BucketSizes = bucketSizes;
        BlocksPerPartition = blocksPerPartition;
        PartitionCount = partitionCount;
        Pinned = pinned;
        long totalBucketBytes = 0;
        for (int index = 0; index < bucketSizes.Length; index++)
        {
            totalBucketBytes += bucketSizes[index];
        }

        TotalBucketBytes = totalBucketBytes;
    }

    /// <summary>
    /// 默认布局：1 KiB 到 128 KiB，32 块/分区，固定内存。
    /// </summary>
    internal static readonly MqttZeroMemoryPoolLayout Default =
        new(
            [1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072],
            blocksPerPartition: 32,
            partitionCount: Math.Max(1, Environment.ProcessorCount),
            pinned: true);

    /// <summary>
    /// 获取按升序排列的桶尺寸。
    /// </summary>
    internal int[] BucketSizes { get; }

    /// <summary>
    /// 获取每个 CPU 分区缓存的块数。
    /// </summary>
    internal int BlocksPerPartition { get; }

    /// <summary>
    /// 获取 CPU 分区数。
    /// </summary>
    internal int PartitionCount { get; }

    /// <summary>
    /// 获取池自建块是否固定内存。
    /// </summary>
    internal bool Pinned { get; }

    /// <summary>
    /// 获取最小块大小。
    /// </summary>
    internal int MinimumBufferSize => BucketSizes[0];

    /// <summary>
    /// 获取最大块大小。
    /// </summary>
    internal int MaximumBufferSize => BucketSizes[^1];

    /// <summary>
    /// 获取全部桶尺寸之和。
    /// </summary>
    internal long TotalBucketBytes { get; }

    /// <summary>
    /// 获取固定布局的最大缓存容量。
    /// </summary>
    internal long MaximumCachedCapacityBytes =>
        TotalBucketBytes * PartitionCount * BlocksPerPartition;

    /// <summary>
    /// 获取指定长度对应的桶索引。
    /// </summary>
    /// <param name="length">请求长度。</param>
    /// <returns>桶索引。</returns>
    internal int GetBucketIndex(int length)
    {
        return MqttZeroMemoryPoolSizeMap.GetBucketIndex(
            BucketSizes,
            MinimumBufferSize,
            length);
    }

}
