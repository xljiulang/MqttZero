using System.Threading;
using System.Runtime.CompilerServices;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为单个 Kestrel 包装器复用缓冲区 Owner。
/// </summary>
internal sealed class MqttZeroKestrelBlockOwnerPool
{
    [ThreadStatic] private static MqttZeroKestrelBlockOwnerPool? ThreadOwnerPool;
    [ThreadStatic] private static MqttZeroKestrelBlockOwner? ThreadOwner;

    private readonly MqttZeroKestrelBlockBufferPool _buffers;
    private readonly int _capacity;
    private MqttZeroKestrelBlockOwner? _head;
    private int _count;
    private int _stopped;

    /// <summary>
    /// 初始化固定容量 Owner 池。
    /// </summary>
    /// <param name="buffers">进程级共享缓冲池。</param>
    /// <param name="capacity">最大缓存 Owner 数。</param>
    public MqttZeroKestrelBlockOwnerPool(
        MqttZeroKestrelBlockBufferPool buffers,
        int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _buffers = buffers;
        _capacity = capacity;
    }

    /// <summary>
    /// 租用一个包装缓冲区的 Owner。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>缓冲区 Owner。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public MqttZeroKestrelBlockOwner Rent(int size)
    {
        MqttZeroKestrelBlockOwner? owner = null;
        if (ReferenceEquals(ThreadOwnerPool, this))
        {
            owner = ThreadOwner;
            ThreadOwner = null;
        }

        if (owner != null &&
            owner.TryReuse(size, _buffers, out _))
        {
            return owner;
        }

        if (owner != null)
        {
            owner.Detach(out byte[] oldBuffer, out bool oldIsFallback);
            _buffers.Return(oldBuffer, oldIsFallback);
        }

        owner ??= TakeOwner();
        owner ??= new MqttZeroKestrelBlockOwner(this);
        byte[] buffer = _buffers.Rent(size, out bool isFallback);
        owner.Activate(buffer, isFallback);

        return owner;
    }

    /// <summary>
    /// 接收已归还的 Owner。
    /// </summary>
    /// <param name="owner">Owner。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Return(MqttZeroKestrelBlockOwner owner)
    {
        if (Volatile.Read(ref _stopped) != 0)
        {
            owner.Detach(out byte[] stoppedBuffer, out bool stoppedIsFallback);
            _buffers.Return(stoppedBuffer, stoppedIsFallback);
            return;
        }

        if (ReferenceEquals(ThreadOwnerPool, this) &&
            ThreadOwner == null)
        {
            ThreadOwner = owner;
            return;
        }

        if (!ReferenceEquals(ThreadOwnerPool, this))
        {
            MqttZeroKestrelBlockOwner? previous = ThreadOwner;
            MqttZeroKestrelBlockOwnerPool? previousPool = ThreadOwnerPool;
            ThreadOwnerPool = this;
            ThreadOwner = owner;
            previousPool?.ReleaseCachedOwner(previous);
            return;
        }

        owner.Detach(out byte[] buffer, out bool isFallback);
        _buffers.Return(buffer, isFallback);
        if (ThreadOwner == null)
        {
            ThreadOwner = owner;
            return;
        }

        AddOwner(owner);
    }

    /// <summary>
    /// 释放线程缓存中的 Owner 和缓冲区。
    /// </summary>
    /// <param name="owner">缓存 Owner；没有缓存时为空。</param>
    private void ReleaseCachedOwner(MqttZeroKestrelBlockOwner? owner)
    {
        if (owner == null)
        {
            return;
        }

        owner.Detach(out byte[] buffer, out bool isFallback);
        _buffers.Return(buffer, isFallback);
        AddOwner(owner);
    }

    /// <summary>
    /// 停止复用新的 Owner。
    /// </summary>
    public void Stop()
    {
        if (Interlocked.Exchange(ref _stopped, 1) == 0)
        {
            if (ReferenceEquals(ThreadOwnerPool, this) &&
                ThreadOwner != null)
            {
                MqttZeroKestrelBlockOwner owner = ThreadOwner;
                ThreadOwner = null;
                owner.Detach(out byte[] buffer, out bool isFallback);
                _buffers.Return(buffer, isFallback);
            }

            Interlocked.Exchange(ref _head, null);
            Interlocked.Exchange(ref _count, 0);
        }
    }

    /// <summary>
    /// 从固定容量 Owner 栈取出 Owner。
    /// </summary>
    /// <returns>Owner 或 <see langword="null"/>。</returns>
    private MqttZeroKestrelBlockOwner? TakeOwner()
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _stopped) != 0,
            this);
        while (true)
        {
            MqttZeroKestrelBlockOwner? head =
                Volatile.Read(ref _head);
            if (head == null)
            {
                return null;
            }

            MqttZeroKestrelBlockOwner? next = head.Next;
            if (Interlocked.CompareExchange(
                ref _head,
                next,
                head) == head)
            {
                head.Next = null;
                Interlocked.Decrement(ref _count);
                return head;
            }
        }
    }

    /// <summary>
    /// 将 Owner 放入固定容量栈。
    /// </summary>
    /// <param name="owner">Owner。</param>
    private void AddOwner(MqttZeroKestrelBlockOwner owner)
    {
        if (Volatile.Read(ref _stopped) != 0 ||
            Interlocked.Increment(ref _count) > _capacity)
        {
            Interlocked.Decrement(ref _count);
            return;
        }

        while (true)
        {
            MqttZeroKestrelBlockOwner? head =
                Volatile.Read(ref _head);
            owner.Next = head;
            if (Interlocked.CompareExchange(
                ref _head,
                owner,
                head) == head)
            {
                return;
            }
        }
    }
}
