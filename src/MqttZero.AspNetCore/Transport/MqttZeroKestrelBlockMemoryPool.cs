using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 将 MQTTZero Block Buffer 池适配为 Kestrel MemoryPool。
/// </summary>
internal sealed class MqttZeroKestrelBlockMemoryPool : MemoryPool<byte>
{
    private readonly MqttZeroKestrelBlockBufferPool _buffers;
    private readonly MqttZeroKestrelBlockOwnerPool _owners;
    private int _disposed;

    /// <summary>
    /// 初始化 Kestrel Block MemoryPool wrapper。
    /// </summary>
    /// <param name="buffers">Factory 共享的 Buffer 池。</param>
    /// <param name="arrayCount">固定缓存容量。</param>
    public MqttZeroKestrelBlockMemoryPool(
        MqttZeroKestrelBlockBufferPool buffers,
        int arrayCount)
    {
        _buffers = buffers;
        _owners = new MqttZeroKestrelBlockOwnerPool(buffers, arrayCount);
    }

    /// <summary>
    /// 获取首选最大缓冲区大小。
    /// </summary>
    public override int MaxBufferSize =>
        MqttZeroKestrelBlockBufferBucket.BlockSize;

    /// <summary>
    /// 租用 Kestrel Block Owner。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>Block Owner。</returns>
    public override IMemoryOwner<byte> Rent(int size = -1)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        return _owners.Rent(size);
    }

    /// <summary>
    /// 释放 wrapper。
    /// </summary>
    /// <param name="disposing">是否释放托管资源。</param>
    protected override void Dispose(bool disposing)
    {
        if (disposing &&
            Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _owners.Stop();
        }
    }
}
