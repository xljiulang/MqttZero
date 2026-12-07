using System.Buffers;
using System.Runtime.CompilerServices;

namespace MqttZero.Memory;

/// <summary>
/// 拥有内存池缓冲区的轻量 Owner。
/// </summary>
internal sealed class MqttZeroMemoryPoolOwner : IMemoryOwner<byte>
{
    private byte[]? _buffer;
    private MqttZeroMemoryPool? _pool;

    /// <summary>
    /// 初始化内存池 Owner。
    /// </summary>
    /// <param name="pool">所属内存池。</param>
    /// <param name="buffer">底层缓冲区。</param>
    internal MqttZeroMemoryPoolOwner(
        MqttZeroMemoryPool pool,
        byte[] buffer)
    {
        _pool = pool;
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
        MqttZeroMemoryPool? pool = _pool;
        if (buffer != null && pool != null)
        {
            _buffer = null;
            _pool = null;
            pool.Return(buffer);
        }
    }
}
