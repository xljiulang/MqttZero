using System.Diagnostics;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 缓存固定大小 pinned buffer。
/// </summary>
internal sealed class MqttZeroKestrelBlockBufferBucket
{
    private readonly int _blockSize;
    private readonly byte[]?[] _buffers;
    private SpinLock _lock = new(Debugger.IsAttached);
    private int _index;

    /// <summary>
    /// 初始化固定容量 buffer 桶。
    /// </summary>
    /// <param name="capacity">最大缓存 buffer 数。</param>
    /// <param name="blockSize">固定块大小。</param>
    public MqttZeroKestrelBlockBufferBucket(
        int capacity,
        int blockSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        _blockSize = blockSize;
        _buffers = new byte[capacity][];
    }

    /// <summary>
    /// 获取固定块大小。
    /// </summary>
    public int BlockSize => _blockSize;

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
            _blockSize,
            pinned: true);
    }

    /// <summary>
    /// 归还固定大小 buffer。
    /// </summary>
    /// <param name="buffer">字节数组。</param>
    public void Return(byte[] buffer)
    {
        if (buffer.Length != _blockSize)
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
