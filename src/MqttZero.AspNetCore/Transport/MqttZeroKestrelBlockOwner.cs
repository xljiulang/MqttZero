using System.Buffers;
using System.Runtime.CompilerServices;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 拥有静态 Kestrel 缓冲区的 24 字节不可复用 Owner。
/// </summary>
internal sealed class MqttZeroKestrelBlockOwner : IMemoryOwner<byte>
{
    private byte[]? _buffer;

    /// <summary>
    /// 初始化 bucket Owner。
    /// </summary>
    /// <param name="buffer">底层缓冲区。</param>
    internal MqttZeroKestrelBlockOwner(byte[] buffer)
    {
        _buffer = buffer;
    }

    /// <inheritdoc/>
    public Memory<byte> Memory
    {
        get
        {
            byte[]? buffer = _buffer;
            ObjectDisposedException.ThrowIf(buffer is null, this);
            return new Memory<byte>(buffer);
        }
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Dispose()
    {
        byte[]? buffer = _buffer;
        if (buffer != null)
        {
            _buffer = null;
            MqttZeroKestrelBlockBufferPool.Shared.Return(buffer);
        }
    }
}
