using System.Diagnostics;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 按固定容量和 LIFO 索引缓存 pinned 字节数组。
/// </summary>
internal sealed class MqttZeroKestrelByteArrayBucket : IDisposable
{
    private const int ArrayLength = 4096;

    private readonly byte[]?[] _arrays;
    private readonly MqttZeroKestrelMemoryPoolBudget _budget;
    private SpinLock _lock = new(Debugger.IsAttached);
    private int _index;
    private int _disposed;

    /// <summary>
    /// 初始化固定容量字节数组桶。
    /// </summary>
    /// <param name="budget">共享字节预算。</param>
    /// <param name="capacity">最大缓存数组数。</param>
    public MqttZeroKestrelByteArrayBucket(
        MqttZeroKestrelMemoryPoolBudget budget,
        int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _budget = budget;
        _arrays = new byte[capacity][];
    }

    /// <summary>
    /// 尝试租用固定长度数组。
    /// </summary>
    /// <param name="array">字节数组。</param>
    /// <returns>成功时为 <see langword="true"/>。</returns>
    public bool TryRent(out byte[] array)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        if (TryTake(out array))
        {
            return true;
        }

        if (!_budget.TryReserve(ArrayLength))
        {
            array = [];
            return false;
        }

        array = GC.AllocateUninitializedArray<byte>(
            ArrayLength,
            pinned: true);
        return true;
    }

    /// <summary>
    /// 归还固定长度数组。
    /// </summary>
    /// <param name="array">字节数组。</param>
    public void Return(byte[] array)
    {
        ArgumentNullException.ThrowIfNull(array);
        if (Volatile.Read(ref _disposed) != 0 ||
            !TryAdd(array))
        {
            _budget.Release(array.Length);
        }
    }

    /// <summary>
    /// 清空缓存数组并释放预算。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        while (TryTake(out byte[] array))
        {
            _budget.Release(array.Length);
        }
    }

    /// <summary>
    /// 从固定容量数组栈取出缓冲区。
    /// </summary>
    /// <param name="array">字节数组。</param>
    /// <returns>成功时为 <see langword="true"/>。</returns>
    private bool TryTake(out byte[] array)
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index == 0)
            {
                array = [];
                return false;
            }

            int position = --_index;
            array = _arrays[position] ?? [];
            _arrays[position] = null;
            return array.Length != 0;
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
    /// 将缓冲区放入固定容量数组栈。
    /// </summary>
    /// <param name="array">字节数组。</param>
    /// <returns>成功时为 <see langword="true"/>。</returns>
    private bool TryAdd(byte[] array)
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index >= _arrays.Length)
            {
                return false;
            }

            _arrays[_index++] = array;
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
