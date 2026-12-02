namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 管理共享 8 KiB pinned buffer 和每线程一级快槽。
/// </summary>
internal sealed class MqttZeroKestrelBlockBufferPool
{
    [ThreadStatic] private static byte[]? ThreadBuffer;

    private readonly MqttZeroKestrelBlockBufferBucket _bucket;

    /// <summary>
    /// 初始化共享 Block Buffer 池。
    /// </summary>
    /// <param name="capacity">最大缓存 buffer 数。</param>
    public MqttZeroKestrelBlockBufferPool(int capacity)
    {
        _bucket = new MqttZeroKestrelBlockBufferBucket(capacity);
    }

    /// <summary>
    /// 获取缓存 buffer 数。
    /// </summary>
    public int CachedBufferCountForTest
    {
        get
        {
            int count = _bucket.Count;
            if (ThreadBuffer != null)
            {
                count++;
            }

            return count;
        }
    }

    /// <summary>
    /// 租用一个固定 8 KiB buffer。
    /// </summary>
    /// <returns>字节数组。</returns>
    public byte[] RentFixed()
    {
        byte[]? buffer = ThreadBuffer;
        ThreadBuffer = null;
        return buffer ?? _bucket.Rent();
    }

    /// <summary>
    /// 归还固定 8 KiB buffer。
    /// </summary>
    /// <param name="buffer">字节数组。</param>
    public void ReturnFixed(byte[] buffer)
    {
        if (buffer.Length != MqttZeroKestrelBlockBufferBucket.BlockSize)
        {
            return;
        }

        if (ThreadBuffer == null)
        {
            ThreadBuffer = buffer;
        }
        else
        {
            _bucket.Return(buffer);
        }
    }
}
