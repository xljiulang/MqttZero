using System.Buffers;

namespace MqttZero.Tests.Support;

/// <summary>
/// 统计未归还字节数的数组池测试替身。
/// </summary>
internal sealed class TrackingArrayPool : ArrayPool<byte>, IDisposable
{
    private readonly ArrayPool<byte> _inner = ArrayPool<byte>.Shared;
    private long _outstandingBytes;
    private long _rentCount;

    /// <summary>
    /// 获取当前未归还的字节数。
    /// </summary>
    public long OutstandingBytes
    {
        get
        {
            return Interlocked.Read(ref _outstandingBytes);
        }
    }

    /// <summary>
    /// 获取累计租用次数。
    /// </summary>
    public long RentCount
    {
        get
        {
            return Interlocked.Read(ref _rentCount);
        }
    }

    /// <inheritdoc/>
    public override byte[] Rent(int minimumLength)
    {
        byte[] buffer = _inner.Rent(minimumLength);
        Interlocked.Increment(ref _rentCount);
        Interlocked.Add(ref _outstandingBytes, buffer.Length);
        return buffer;
    }

    /// <inheritdoc/>
    public override void Return(byte[] array, bool clearArray = false)
    {
        Interlocked.Add(ref _outstandingBytes, -array.Length);
        _inner.Return(array, clearArray);
    }

    /// <inheritdoc/>
    public void Dispose()
    {
    }
}
