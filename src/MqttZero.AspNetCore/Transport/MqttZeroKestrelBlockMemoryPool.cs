using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 将共享 ByteArrayPool 适配为 Kestrel MemoryPool。
/// </summary>
internal sealed class MqttZeroKestrelBlockMemoryPool : MemoryPool<byte>
{
    private readonly MqttZeroKestrelByteArrayPool _arrays;
    private readonly MqttZeroKestrelMemoryPoolBlockBucket _blocks = new();
    private readonly int _blockSize;
    private int _disposed;

    /// <summary>
    /// 初始化 Kestrel 固定块池。
    /// </summary>
    /// <param name="arrays">Factory 共享的字节数组池。</param>
    /// <param name="blockSize">块大小。</param>
    public MqttZeroKestrelBlockMemoryPool(
        MqttZeroKestrelByteArrayPool arrays,
        int blockSize)
    {
        _arrays = arrays;
        _blockSize = blockSize;
    }

    /// <summary>
    /// 获取最大缓冲区大小。
    /// </summary>
    public override int MaxBufferSize => _blockSize;

    /// <summary>
    /// 租用固定大小内存块。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>内存块所有者。</returns>
    public override IMemoryOwner<byte> Rent(int size = -1)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        if (size > _blockSize)
        {
            throw new ArgumentOutOfRangeException(
                nameof(size),
                size,
                $"The maximum Kestrel transfer block size is {_blockSize} bytes.");
        }

        MqttZeroKestrelMemoryPoolBlock? block = _blocks.Take();
        block ??= new MqttZeroKestrelMemoryPoolBlock(this);
        block.Activate(_arrays.Rent());
        return block;
    }

    /// <summary>
    /// 接收已归还内存块。
    /// </summary>
    /// <param name="block">内存块。</param>
    public void ReturnBlock(MqttZeroKestrelMemoryPoolBlock block)
    {
        byte[] buffer = block.Detach();
        _arrays.Return(buffer);
        if (Volatile.Read(ref _disposed) == 0)
        {
            _blocks.Add(block);
        }
    }

    /// <summary>
    /// 释放 wrapper。
    /// </summary>
    /// <param name="disposing">是否释放托管资源。</param>
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            Interlocked.Exchange(ref _disposed, 1);
        }
    }
}
