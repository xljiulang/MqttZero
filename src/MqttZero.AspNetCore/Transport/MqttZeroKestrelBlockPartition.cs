using System.Diagnostics;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为一个 CPU Partition 缓存固定数量的缓冲区。
/// </summary>
internal sealed class MqttZeroKestrelBlockPartition
{
    private readonly byte[]?[] _buffers;
    private SpinLock _lock = new(Debugger.IsAttached);
    private int _index;

    /// <summary>
    /// 初始化一个 CPU Partition。
    /// </summary>
    /// <param name="capacity">最大缓存缓冲区数量。</param>
    internal MqttZeroKestrelBlockPartition(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _buffers = new byte[capacity][];
    }

    /// <summary>
    /// 获取当前缓存的缓冲区数量。
    /// </summary>
    internal int Count => Volatile.Read(ref _index);

    /// <summary>
    /// 获取最大缓存缓冲区数量。
    /// </summary>
    internal int Capacity => _buffers.Length;

    /// <summary>
    /// 尝试租用一个缓存缓冲区。
    /// </summary>
    /// <param name="buffer">租用的缓冲区。</param>
    /// <returns>存在可用缓冲区时为 <see langword="true"/>。</returns>
    internal bool TryRent(out byte[]? buffer)
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index > 0)
            {
                int position = --_index;
                buffer = _buffers[position];
                _buffers[position] = null;
                if (buffer != null)
                {
                    return true;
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

        buffer = null;
        return false;
    }

    /// <summary>
    /// 尝试缓存归还的缓冲区。
    /// </summary>
    /// <param name="buffer">归还的缓冲区。</param>
    /// <returns>缓冲区成功进入缓存时为 <see langword="true"/>。</returns>
    internal bool TryReturn(byte[] buffer)
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index < _buffers.Length)
            {
                _buffers[_index++] = buffer;
                return true;
            }
        }
        finally
        {
            if (lockTaken)
            {
                _lock.Exit(false);
            }
        }

        return false;
    }
}
