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
    private bool _returned;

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

    /// <summary>获取或设置 Owner 栈中的下一个节点。</summary>
    internal MqttZeroKestrelBlockOwner? Next { get; set; }

    /// <summary>获取拥有当前 Owner 的池。</summary>
    internal MqttZeroKestrelBlockOwnerPool OwnerPool => _ownerPool;

    /// <summary>
    /// 尝试复用线程缓存中保留的缓冲区。
    /// </summary>
    /// <param name="requestedSize">请求大小。</param>
    /// <param name="buffers">所属缓冲池。</param>
    /// <param name="isFallback">缓存的缓冲区是否来自 Shared。</param>
    /// <returns>能够复用时为 <see langword="true"/>。</returns>
    internal bool TryReuse(
        int requestedSize,
        MqttZeroKestrelBlockBufferPool buffers,
        out bool isFallback)
    {
        int requiredSize = requestedSize < 0
            ? buffers.MaxBufferSize
            : requestedSize;
        bool canReuse = _isFallback
            ? _buffer.Length >= requiredSize
            : _buffer.Length == buffers.GetBucketSize(requiredSize);
        if (!canReuse)
        {
            isFallback = false;
            return false;
        }

        _returned = false;
        isFallback = _isFallback;
        return true;
    }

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
        _returned = false;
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
        if (!_returned)
        {
            _returned = true;
            _ownerPool.Return(this);
        }
    }
}
