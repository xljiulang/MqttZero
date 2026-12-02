using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 将固定容量 ByteArrayBucket 适配为 Kestrel MemoryPool。
/// </summary>
internal sealed class MqttZeroKestrelBlockMemoryPool : MemoryPool<byte>
{
    private const int BlockSize = 4096;

    private readonly MqttZeroKestrelByteArrayBucket _arrays;
    private readonly MqttZeroKestrelMemoryPoolBlockBucket _blocks;
    private readonly MqttZeroKestrelMemoryPoolBudget _budget;
    private readonly MqttZeroKestrelMemoryPoolFactory _factory;
    private int _disposed;

    /// <summary>
    /// 初始化 Kestrel 固定块池。
    /// </summary>
    /// <param name="factory">创建该池的工厂。</param>
    /// <param name="budget">共享预算。</param>
    /// <param name="capacity">最大缓存块数。</param>
    public MqttZeroKestrelBlockMemoryPool(
        MqttZeroKestrelMemoryPoolFactory factory,
        MqttZeroKestrelMemoryPoolBudget budget,
        int capacity)
    {
        _factory = factory;
        _budget = budget;
        _arrays = new MqttZeroKestrelByteArrayBucket(budget, capacity);
        _blocks = new MqttZeroKestrelMemoryPoolBlockBucket(capacity);
    }

    /// <summary>
    /// 获取最大缓冲区大小。
    /// </summary>
    public override int MaxBufferSize => BlockSize;

    /// <summary>
    /// 租用固定 4 KiB 内存块。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>内存块所有者。</returns>
    public override IMemoryOwner<byte> Rent(int size = -1)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        if (size > BlockSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(size),
                size,
                $"The maximum Kestrel transfer block size is {BlockSize} bytes.");
        }

        MqttZeroKestrelMemoryPoolBlock? block = _blocks.Take();
        block ??= new MqttZeroKestrelMemoryPoolBlock(this);
        bool isFallback = false;
        if (!_arrays.TryRent(out byte[] buffer))
        {
            buffer = ArrayPool<byte>.Shared.Rent(BlockSize);
            _budget.RecordFallbackRent(buffer.Length);
            isFallback = true;
        }

        block.Activate(buffer, isFallback);
        return block;
    }

    /// <summary>
    /// 接收已归还内存块。
    /// </summary>
    /// <param name="block">内存块。</param>
    public void ReturnBlock(MqttZeroKestrelMemoryPoolBlock block)
    {
        block.Detach(out byte[] buffer, out bool isFallback);
        if (isFallback)
        {
            _budget.RecordFallbackReturn(buffer.Length);
            ArrayPool<byte>.Shared.Return(buffer);
        }
        else if (buffer.Length != 0)
        {
            _arrays.Return(buffer);
        }

        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        _blocks.TryAdd(block);
    }

    /// <summary>
    /// 释放池缓存。
    /// </summary>
    /// <param name="disposing">是否释放托管资源。</param>
    protected override void Dispose(bool disposing)
    {
        if (disposing &&
            Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _arrays.Dispose();
            _factory.Unregister(this);
        }
    }
}
