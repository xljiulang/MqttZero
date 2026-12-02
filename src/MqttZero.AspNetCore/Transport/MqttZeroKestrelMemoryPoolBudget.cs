namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 管理 Kestrel 固定块池共享字节预算。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolBudget
{
    private readonly long _maximumBytes;
    private long _committedBytes;
    private long _fallbackBytes;
    private long _fallbackCount;

    /// <summary>
    /// 初始化内存池预算。
    /// </summary>
    /// <param name="maximumBytes">最大字节数。</param>
    public MqttZeroKestrelMemoryPoolBudget(long maximumBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumBytes);
        _maximumBytes = maximumBytes;
    }

    /// <summary>
    /// 获取回退次数。
    /// </summary>
    public long FallbackCount => Volatile.Read(ref _fallbackCount);

    /// <summary>
    /// 尝试预留主池字节。
    /// </summary>
    /// <param name="byteCount">字节数量。</param>
    /// <returns>成功时为 <see langword="true"/>。</returns>
    public bool TryReserve(int byteCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(byteCount);
        while (true)
        {
            long current = Volatile.Read(ref _committedBytes);
            if (byteCount > _maximumBytes - current)
            {
                return false;
            }

            if (Interlocked.CompareExchange(
                ref _committedBytes,
                current + byteCount,
                current) == current)
            {
                return true;
            }
        }
    }

    /// <summary>
    /// 归还主池字节。
    /// </summary>
    /// <param name="byteCount">字节数量。</param>
    public void Release(int byteCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(byteCount);
        Interlocked.Add(ref _committedBytes, -byteCount);
    }

    /// <summary>
    /// 记录一次回退租用。
    /// </summary>
    /// <param name="byteCount">字节数量。</param>
    public void RecordFallbackRent(int byteCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(byteCount);
        Interlocked.Add(ref _fallbackBytes, byteCount);
        Interlocked.Increment(ref _fallbackCount);
    }

    /// <summary>
    /// 记录一次回退归还。
    /// </summary>
    /// <param name="byteCount">字节数量。</param>
    public void RecordFallbackReturn(int byteCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(byteCount);
        Interlocked.Add(ref _fallbackBytes, -byteCount);
    }
}
