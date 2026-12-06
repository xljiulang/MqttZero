using System.Runtime.CompilerServices;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为单个 Kestrel 包装器租用独立 Owner 和池化缓冲区。
/// </summary>
internal sealed class MqttZeroKestrelBlockOwnerPool
{
    private readonly MqttZeroKestrelBlockBufferPool _buffers;
    private int _stopped;

    /// <summary>
    /// 初始化 Owner 池。
    /// </summary>
    /// <param name="buffers">进程级共享缓冲池。</param>
    public MqttZeroKestrelBlockOwnerPool(
        MqttZeroKestrelBlockBufferPool buffers)
    {
        _buffers = buffers;
    }

    /// <summary>
    /// 租用一个拥有池化缓冲区的独立 Owner。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>缓冲区 Owner。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public MqttZeroKestrelBlockOwner Rent(int size)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _stopped) != 0,
            this);
        MqttZeroKestrelBlockOwner owner = new(this);
        byte[] buffer = _buffers.Rent(size, out bool isFallback);
        owner.Activate(buffer, isFallback);
        return owner;
    }

    /// <summary>
    /// 接收已归还的 Owner；Owner 实例不复用，避免旧租约误归还新租约。
    /// </summary>
    /// <param name="owner">Owner。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Return(MqttZeroKestrelBlockOwner owner)
    {
        owner.Detach(out byte[] buffer, out bool isFallback);
        _buffers.Return(buffer, isFallback);
    }

    /// <summary>
    /// 停止接受新的 Owner 租用。
    /// </summary>
    public void Stop()
    {
        Interlocked.Exchange(ref _stopped, 1);
    }
}
