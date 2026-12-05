using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 将 MQTTZero 缓冲池适配为 Kestrel MemoryPool。
/// </summary>
internal sealed class MqttZeroKestrelBlockMemoryPool : MemoryPool<byte>
{
    private readonly MqttZeroKestrelBlockBufferPool _buffers;
    private readonly MqttZeroKestrelBlockOwnerPool _owners;
    private int _disposed;

    /// <summary>
    /// 初始化 Kestrel MemoryPool 包装器。
    /// </summary>
    /// <param name="buffers">进程级共享缓冲池。</param>
    /// <param name="ownerCacheCapacity">Owner 缓存容量。</param>
    public MqttZeroKestrelBlockMemoryPool(
        MqttZeroKestrelBlockBufferPool buffers,
        int ownerCacheCapacity)
    {
        _buffers = buffers;
        _owners = new MqttZeroKestrelBlockOwnerPool(
            buffers,
            ownerCacheCapacity);
    }

    /// <summary>
    /// 获取首选最大缓冲区大小。
    /// </summary>
    public override int MaxBufferSize => _buffers.MaxBufferSize;

    /// <summary>
    /// 租用 Kestrel 缓冲区 Owner。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>缓冲区 Owner。</returns>
    public override IMemoryOwner<byte> Rent(int size = -1)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        return _owners.Rent(size);
    }

    /// <summary>
    /// 释放包装器。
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
