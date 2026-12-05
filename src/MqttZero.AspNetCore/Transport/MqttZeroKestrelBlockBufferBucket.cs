using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 拥有一个 2 的幂尺寸桶及其 CPU Partition。
/// </summary>
internal sealed class MqttZeroKestrelBlockBufferBucket
{
    private readonly MqttZeroKestrelBlockPartition[] _partitions;
    private readonly int _capacity;
    private int _owned;

    /// <summary>
    /// 初始化一个尺寸桶。
    /// </summary>
    /// <param name="blockSize">精确的缓冲区大小。</param>
    /// <param name="partitionCount">CPU Partition 数量。</param>
    internal MqttZeroKestrelBlockBufferBucket(
        int blockSize,
        int partitionCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        BlockSize = blockSize;
        _partitions = new MqttZeroKestrelBlockPartition[partitionCount];
        for (int index = 0; index < _partitions.Length; index++)
        {
            _partitions[index] = new MqttZeroKestrelBlockPartition(
                MqttZeroKestrelPoolLayout.BlocksPerPartition);
        }

        _capacity = checked(
            partitionCount *
            MqttZeroKestrelPoolLayout.BlocksPerPartition);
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
    /// 获取当前拥有的自建缓冲区数量。
    /// </summary>
    internal int OwnedCount => Volatile.Read(ref _owned);

    /// <summary>
    /// 获取 CPU Partition 数量。
    /// </summary>
    internal int PartitionCount => _partitions.Length;

    /// <summary>
    /// 获取当前缓存的缓冲区总数。
    /// </summary>
    internal int CachedCount
    {
        get
        {
            int count = 0;
            foreach (MqttZeroKestrelBlockPartition partition in _partitions)
            {
                count += partition.Count;
            }

            return count;
        }
    }

    /// <summary>
    /// 获取一个用于测试的 Partition。
    /// </summary>
    /// <param name="index">Partition 索引。</param>
    /// <returns>对应的 Partition。</returns>
    internal MqttZeroKestrelBlockPartition GetPartitionForTest(int index)
    {
        return _partitions[index];
    }

    /// <summary>
    /// 尝试从当前 CPU Partition 租用一个缓存缓冲区。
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
    /// 尝试将归还的缓冲区缓存到 CPU Partition。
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
    /// 释放一个自建缓冲区所有权槽位。
    /// </summary>
    internal void ReleaseOwned()
    {
        Interlocked.Decrement(ref _owned);
    }
}
