using System.Buffers;
using System.Diagnostics;
using System.Threading;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为单个 Kestrel wrapper 复用 Block Owner。
/// </summary>
internal sealed class MqttZeroKestrelBlockOwnerPool
{
    private readonly MqttZeroKestrelBlockBufferPool _buffers;
    private readonly MqttZeroKestrelBlockOwner?[] _owners;
    private SpinLock _lock = new(Debugger.IsAttached);
    private int _index;
    private int _stopped;

    /// <summary>
    /// 初始化固定容量 Owner 池。
    /// </summary>
    /// <param name="buffers">共享 Buffer 池。</param>
    /// <param name="capacity">最大缓存 Owner 数。</param>
    public MqttZeroKestrelBlockOwnerPool(
        MqttZeroKestrelBlockBufferPool buffers,
        int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _buffers = buffers;
        _owners = new MqttZeroKestrelBlockOwner[capacity];
    }

    /// <summary>
    /// 租用一个包装 buffer 的 Owner。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>Block Owner。</returns>
    public MqttZeroKestrelBlockOwner Rent(int size)
    {
        MqttZeroKestrelBlockOwner? owner = TakeOwner();
        owner ??= new MqttZeroKestrelBlockOwner(this);
        if (size > _buffers.BlockSize)
        {
            owner.Activate(ArrayPool<byte>.Shared.Rent(size), true);
        }
        else
        {
            owner.Activate(_buffers.RentFixed(), false);
        }

        return owner;
    }

    /// <summary>
    /// 接收已归还的 Owner。
    /// </summary>
    /// <param name="owner">Owner。</param>
    public void Return(MqttZeroKestrelBlockOwner owner)
    {
        owner.Detach(out byte[] buffer, out bool isFallback);
        if (isFallback)
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
        else
        {
            _buffers.ReturnFixed(buffer);
        }

        AddOwner(owner);
    }

    /// <summary>
    /// 停止复用新的 Owner。
    /// </summary>
    public void Stop()
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (Interlocked.Exchange(ref _stopped, 1) == 0)
            {
                Array.Clear(_owners);
                _index = 0;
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

    /// <summary>
    /// 从固定容量 Owner 栈取出 Owner。
    /// </summary>
    /// <returns>Owner 或 <see langword="null"/>。</returns>
    private MqttZeroKestrelBlockOwner? TakeOwner()
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            ObjectDisposedException.ThrowIf(
                Volatile.Read(ref _stopped) != 0,
                this);
            if (_index == 0)
            {
                return null;
            }

            int position = --_index;
            MqttZeroKestrelBlockOwner? owner = _owners[position];
            _owners[position] = null;
            return owner;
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
    /// 将 Owner 放入固定容量栈。
    /// </summary>
    /// <param name="owner">Owner。</param>
    private void AddOwner(MqttZeroKestrelBlockOwner owner)
    {
        bool lockTaken = false;
        try
        {
            _lock.Enter(ref lockTaken);
            if (Volatile.Read(ref _stopped) == 0 &&
                _index < _owners.Length)
            {
                _owners[_index++] = owner;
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
