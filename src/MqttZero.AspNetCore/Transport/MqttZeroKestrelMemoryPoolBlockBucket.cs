using System.Diagnostics;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 按固定容量和 LIFO 索引缓存 Kestrel 内存块 owner。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolBlockBucket
{
    private readonly MqttZeroKestrelMemoryPoolBlock?[] _blocks;
    private SpinLock _lock = new(Debugger.IsAttached);
    private int _index;

    /// <summary>
    /// 初始化固定容量块桶。
    /// </summary>
    /// <param name="capacity">最大缓存块数。</param>
    public MqttZeroKestrelMemoryPoolBlockBucket(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _blocks = new MqttZeroKestrelMemoryPoolBlock[capacity];
    }

    /// <summary>
    /// 从固定容量块栈取出 owner。
    /// </summary>
    /// <returns>内存块或 <see langword="null"/>。</returns>
    public MqttZeroKestrelMemoryPoolBlock? Take()
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index == 0)
            {
                return null;
            }

            int position = --_index;
            MqttZeroKestrelMemoryPoolBlock? block =
                _blocks[position];
            _blocks[position] = null;
            return block;
        }
        finally
        {
            if (lockTaken)
            {
                _lock.Exit(false);
            }
        }
    }

    /// <summary>
    /// 将 owner 放入固定容量块栈。
    /// </summary>
    /// <param name="block">内存块。</param>
    /// <returns>成功时为 <see langword="true"/>。</returns>
    public bool TryAdd(MqttZeroKestrelMemoryPoolBlock block)
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index >= _blocks.Length)
            {
                return false;
            }

            _blocks[_index++] = block;
            return true;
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
