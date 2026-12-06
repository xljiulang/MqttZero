using System.Buffers;
using System.Runtime.CompilerServices;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 包装 MQTTZero Kestrel 缓冲区的 IMemoryOwner。
/// </summary>
internal sealed class MqttZeroKestrelBlockOwner : IMemoryOwner<byte>
{
    private readonly MqttZeroKestrelBlockOwnerPool _ownerPool;
    private byte[] _buffer = [];
    private bool _isFallback;
    private int _returned;

    /// <summary>
    /// 初始化 Kestrel 缓冲区 Owner。
    /// </summary>
    /// <param name="ownerPool">拥有该 owner 的池。</param>
    public MqttZeroKestrelBlockOwner(
        MqttZeroKestrelBlockOwnerPool ownerPool)
    {
        _ownerPool = ownerPool;
    }

    /// <summary>
    /// 获取固定块内存。
    /// </summary>
    public Memory<byte> Memory => _buffer;

    /// <summary>
    /// 获取当前缓冲区是否来自 Shared ArrayPool。
    /// </summary>
    internal bool IsFallbackForTest => _isFallback;

    /// <summary>
    /// 激活 Owner。
    /// </summary>
    /// <param name="buffer">缓冲区。</param>
    /// <param name="isFallback">是否来自 Shared。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Activate(byte[] buffer, bool isFallback)
    {
        _buffer = buffer;
        _isFallback = isFallback;
        Volatile.Write(ref _returned, 0);
    }

    /// <summary>
    /// 分离缓冲区和来源标记。
    /// </summary>
    /// <param name="buffer">缓冲区。</param>
    /// <param name="isFallback">是否来自 Shared。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Detach(out byte[] buffer, out bool isFallback)
    {
        buffer = _buffer;
        isFallback = _isFallback;
        _buffer = [];
        _isFallback = false;
    }

    /// <summary>
    /// 幂等归还 Owner。
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _returned, 1) == 0)
        {
            _ownerPool.Return(this);
        }
    }
}
