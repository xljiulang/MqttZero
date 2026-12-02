using System.Diagnostics;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 按 scalable LIFO 索引缓存 pinned 字节数组。
/// </summary>
internal sealed class MqttZeroKestrelByteArrayBucket : IDisposable
{
    private byte[]?[] _arrays;
    private SpinLock _lock = new(Debugger.IsAttached);
    private readonly int _arrayLength;
    private int _index;
    private int _disposed;

    /// <summary>
    /// 初始化可扩展字节数组桶。
    /// </summary>
    /// <param name="arrayLength">数组长度。</param>
    public MqttZeroKestrelByteArrayBucket(int arrayLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(arrayLength);
        _arrayLength = arrayLength;
        _arrays = new byte[Environment.ProcessorCount][];
    }

    /// <summary>
    /// 获取当前缓存数组数。
    /// </summary>
    public int Count => Volatile.Read(ref _index);

    /// <summary>
    /// 从桶中租用一个 pinned 数组。
    /// </summary>
    /// <returns>字节数组。</returns>
    public byte[] Rent()
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        if (TryTake(out byte[] array))
        {
            return array;
        }

        return GC.AllocateUninitializedArray<byte>(
            _arrayLength,
            pinned: true);
    }

    /// <summary>
    /// 归还数组到 scalable 桶。
    /// </summary>
    /// <param name="array">字节数组。</param>
    public void Return(byte[] array)
    {
        ArgumentNullException.ThrowIfNull(array);
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (_index >= _arrays.Length)
            {
                Array.Resize(ref _arrays, checked(_arrays.Length * 2));
            }

            _arrays[_index++] = array;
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
    /// 清空所有缓存数组。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        while (TryTake(out _))
        {
        }
    }

    /// <summary>
    /// 从 scalable LIFO 栈取出数组。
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
}
