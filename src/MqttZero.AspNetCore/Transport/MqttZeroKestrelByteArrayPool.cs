namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 在 scalable 数组桶之前提供每线程单数组缓存。
/// </summary>
internal sealed class MqttZeroKestrelByteArrayPool : IDisposable
{
    private readonly MqttZeroKestrelByteArrayBucket _bucket;
    private readonly ThreadLocal<MqttZeroKestrelByteArraySlot> _threadSlots = new(static () => new MqttZeroKestrelByteArraySlot(), trackAllValues: true);
    private int _disposed;

    /// <summary>
    /// 初始化共享字节数组池。
    /// </summary>
    /// <param name="arrayLength">数组长度。</param>
    public MqttZeroKestrelByteArrayPool(int arrayLength)
    {
        _bucket = new MqttZeroKestrelByteArrayBucket(arrayLength);
    }

    /// <summary>
    /// 租用字节数组。
    /// </summary>
    /// <returns>字节数组。</returns>
    public byte[] Rent()
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        byte[]? array = _threadSlots.Value?.Take();
        return array ?? _bucket.Rent();
    }

    /// <summary>
    /// 归还字节数组。
    /// </summary>
    /// <param name="array">字节数组。</param>
    public void Return(byte[] array)
    {
        ArgumentNullException.ThrowIfNull(array);
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        MqttZeroKestrelByteArraySlot? slot = _threadSlots.Value;
        if (slot == null || !slot.TryOffer(array))
        {
            _bucket.Return(array);
        }
    }

    /// <summary>
    /// 获取线程槽和共享桶中的缓存数组数。
    /// </summary>
    public int CachedArrayCountForTest
    {
        get
        {
            int count = _bucket.Count;
            foreach (MqttZeroKestrelByteArraySlot slot in
                _threadSlots.Values)
            {
                if (slot.HasArray)
                {
                    count++;
                }
            }

            return count;
        }
    }

    /// <summary>
    /// 清空线程槽和共享桶。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (MqttZeroKestrelByteArraySlot slot in
            _threadSlots.Values)
        {
            byte[]? array = slot.Take();
            if (array != null)
            {
                _bucket.Return(array);
            }
        }

        _bucket.Dispose();
    }
}
