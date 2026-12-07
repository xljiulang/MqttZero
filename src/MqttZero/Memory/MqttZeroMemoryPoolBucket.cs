using System.Threading;

namespace MqttZero.Memory;

/// <summary>
/// 拥有一个 2 的幂尺寸桶及其 CPU 分区。
/// </summary>
internal sealed class MqttZeroMemoryPoolBucket
{
    private readonly MqttZeroMemoryPoolPartition[] _partitions;
    private readonly int _capacity;
    private int _owned;

    /// <summary>
    /// 初始化一个尺寸桶。
    /// </summary>
    /// <param name="blockSize">精确的缓冲区大小。</param>
    /// <param name="partitionCount">CPU 分区数量。</param>
    /// <param name="blocksPerPartition">每个分区缓存的块数。</param>
    internal MqttZeroMemoryPoolBucket(
        int blockSize,
        int partitionCount,
        int blocksPerPartition)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blocksPerPartition);
        BlockSize = blockSize;
        _partitions = new MqttZeroMemoryPoolPartition[partitionCount];
        for (int index = 0; index < _partitions.Length; index++)
        {
            _partitions[index] = new MqttZeroMemoryPoolPartition(
                blocksPerPartition);
        }

        _capacity = checked(partitionCount * blocksPerPartition);
    }

    /// <summary>
    /// 获取精确的缓冲区大小。
    /// </summary>
    internal int BlockSize { get; }

    /// <summary>
    /// 获取自建池最多拥有的缓冲区数量。
    /// </summary>
    internal int Capacity => _capacity;

    /// <summary>
    /// 获取当前拥有的缓冲区数量。
    /// </summary>
    internal int OwnedCount => Volatile.Read(ref _owned);

    /// <summary>
    /// 获取当前缓存的缓冲区数量。
    /// </summary>
    internal int CachedCount
    {
        get
        {
            int total = 0;
            for (int index = 0; index < _partitions.Length; index++)
            {
                total += _partitions[index].Count;
            }

            return total;
        }
    }

    /// <summary>
    /// 获取 CPU 分区数量。
    /// </summary>
    internal int PartitionCount => _partitions.Length;

    /// <summary>
    /// 获取一个用于测试的分区。
    /// </summary>
    /// <param name="index">分区索引。</param>
    /// <returns>对应的分区。</returns>
    internal MqttZeroMemoryPoolPartition GetPartitionForTest(int index)
    {
        return _partitions[index];
    }

    /// <summary>
    /// 尝试从当前 CPU 分区租用一个缓存缓冲区。
    /// </summary>
    /// <param name="processorId">当前处理器标识。</param>
    /// <param name="buffer">租用的缓冲区。</param>
    /// <returns>成功命中缓存时为 <see langword="true"/>。</returns>
    internal bool TryRent(int processorId, out byte[]? buffer)
    {
        int partitionCount = _partitions.Length;
        int start = (int)((uint)processorId % (uint)partitionCount);
        if (_partitions[start].TryRent(out buffer))
        {
            return true;
        }

        for (int offset = 1; offset < partitionCount; offset++)
        {
            int index = start + offset;
            if (index >= partitionCount)
            {
                index -= partitionCount;
            }

            if (_partitions[index].TryRent(out buffer))
            {
                return true;
            }
        }

        buffer = null;
        return false;
    }

    /// <summary>
    /// 尝试将归还的缓冲区缓存到 CPU 分区。
    /// </summary>
    /// <param name="processorId">当前处理器标识。</param>
    /// <param name="buffer">归还的缓冲区。</param>
    /// <returns>成功进入缓存时为 <see langword="true"/>。</returns>
    internal bool TryReturn(int processorId, byte[] buffer)
    {
        int partitionCount = _partitions.Length;
        int start = (int)((uint)processorId % (uint)partitionCount);
        if (_partitions[start].TryReturn(buffer))
        {
            return true;
        }

        for (int offset = 1; offset < partitionCount; offset++)
        {
            int index = start + offset;
            if (index >= partitionCount)
            {
                index -= partitionCount;
            }

            if (_partitions[index].TryReturn(buffer))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// 预留一个自建缓冲区所有权槽位。
    /// </summary>
    /// <returns>仍有容量时为 <see langword="true"/>。</returns>
    internal bool TryReserveOwned()
    {
        int current = Volatile.Read(ref _owned);
        while (current < _capacity)
        {
            int observed = Interlocked.CompareExchange(
                ref _owned,
                current + 1,
                current);
            if (observed == current)
            {
                return true;
            }

            current = observed;
        }

        return false;
    }

    /// <summary>
    /// 在超过缓存容量时继续预留所有权槽位。
    /// </summary>
    internal void ReserveOwnedUnbounded()
    {
        Interlocked.Increment(ref _owned);
    }

    /// <summary>
    /// 释放一个自建缓冲区所有权槽位。
    /// </summary>
    internal void ReleaseOwned()
    {
        Interlocked.Decrement(ref _owned);
    }
}
