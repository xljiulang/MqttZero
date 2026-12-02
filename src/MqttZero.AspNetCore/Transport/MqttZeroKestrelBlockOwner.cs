using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 包装 MQTTZero Kestrel Block buffer 的 IMemoryOwner。
/// </summary>
internal sealed class MqttZeroKestrelBlockOwner : IMemoryOwner<byte>
{
    private readonly MqttZeroKestrelBlockOwnerPool _ownerPool;
    private byte[] _buffer = [];
    private bool _isFallback;
    private int _returned;

    /// <summary>
    /// 初始化 Kestrel Block Owner。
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
    /// 激活 owner。
    /// </summary>
    /// <param name="buffer">buffer。</param>
    /// <param name="isFallback">是否来自共享 ArrayPool。</param>
    public void Activate(byte[] buffer, bool isFallback)
    {
        _buffer = buffer;
        _isFallback = isFallback;
        Volatile.Write(ref _returned, 0);
    }

    /// <summary>
    /// 分离 buffer 和来源标记。
    /// </summary>
    /// <param name="buffer">buffer。</param>
    /// <param name="isFallback">是否来自共享 ArrayPool。</param>
    public void Detach(out byte[] buffer, out bool isFallback)
    {
        buffer = _buffer;
        isFallback = _isFallback;
        _buffer = [];
        _isFallback = false;
    }

    /// <summary>
    /// 幂等归还 owner。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _returned, 1) == 0)
        {
            _ownerPool.Return(this);
        }
    }
}
