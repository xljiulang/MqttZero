using System.Diagnostics;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 缓存固定 8 KiB pinned buffer。
/// </summary>
internal sealed class MqttZeroKestrelBlockBufferBucket
{
    /// <summary>
    /// Kestrel Block Buffer 的固定大小。
    /// </summary>
    public const int BlockSize = 8192;

    private readonly byte[]?[] _buffers;
    private SpinLock _lock = new(Debugger.IsAttached);
    private int _index;

    /// <summary>
    /// 初始化固定容量 buffer 桶。
    /// </summary>
    /// <param name="capacity">最大缓存 buffer 数。</param>
    public MqttZeroKestrelBlockBufferBucket(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _buffers = new byte[capacity][];
    }

    /// <summary>
    /// 获取当前缓存 buffer 数。
    /// </summary>
    public int Count => Volatile.Read(ref _index);

    /// <summary>
    /// 获取固定大小 buffer。
    /// </summary>
    /// <returns>字节数组。</returns>
    public byte[] Rent()
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index > 0)
            {
                int position = --_index;
                byte[]? buffer = _buffers[position];
                _buffers[position] = null;
                if (buffer != null)
                {
                    return buffer;
                }
            }
        }
        finally
        {
            if (lockTaken)
            {
                _lock.Exit(false);
            }
        }

        return GC.AllocateUninitializedArray<byte>(
            BlockSize,
            pinned: true);
    }

    /// <summary>
    /// 归还固定大小 buffer。
    /// </summary>
    /// <param name="buffer">字节数组。</param>
    public void Return(byte[] buffer)
    {
        if (buffer.Length != BlockSize)
        {
            return;
        }

        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index < _buffers.Length)
            {
                _buffers[_index++] = buffer;
            }
        }
        finally
        {
            if (lockTaken)
            {
                _lock.Exit(false);
            }
        }
    }
}
