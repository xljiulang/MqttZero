using System.Buffers;

namespace MqttZero.Server.Memory;

/// <summary>
/// 连接自持内存的 IBufferWriter 实现。
/// </summary>
internal sealed class MqttZeroFrameBufferWriter : IBufferWriter<byte>, IDisposable
{
    private byte[] _buffer;
    private int _written;

    /// <summary>
    /// 初始化 MqttZeroFrameBufferWriter 的新实例。
    /// </summary>
    /// <param name="minimumLength">最小长度。</param>
    public MqttZeroFrameBufferWriter(int minimumLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumLength);
        _buffer = new byte[minimumLength];
    }

    /// <summary>
    /// 获取或设置 WrittenMemory。
    /// </summary>
    public ReadOnlyMemory<byte> WrittenMemory
    {
        get
        {
            return _buffer.AsMemory(0, _written);
        }
    }

    /// <summary>
    /// 获取或设置 WrittenCount。
    /// </summary>
    public int WrittenCount
    {
        get
        {
            return _written;
        }
    }

    /// <summary>
    /// 推进。
    /// </summary>
    /// <param name="count">数量。</param>
    public void Advance(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(
            count,
            _buffer.Length - _written,
            nameof(count));

        _written += count;
    }

    /// <summary>
    /// 获取内存。
    /// </summary>
    /// <param name="sizeHint">大小提示。</param>
    /// <returns>可直接写入的字节内存块。</returns>
    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsMemory(_written);
    }

    /// <summary>
    /// 获取跨度。
    /// </summary>
    /// <param name="sizeHint">大小提示。</param>
    /// <returns>可直接写入的字节内存块。</returns>
    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsSpan(_written);
    }

    /// <summary>
    /// 释放。
    /// </summary>
    public void Dispose()
    {
        _buffer = [];
    }

    /// <summary>
    /// 重置。
    /// </summary>
    /// <param name="minimumLength">最小长度。</param>
    public void Reset(int minimumLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumLength);
        if (_buffer.Length < minimumLength)
        {
            _buffer = new byte[minimumLength];
        }

        _written = 0;
    }

    /// <summary>
    /// 确保容量。
    /// </summary>
    /// <param name="sizeHint">大小提示。</param>
    private void EnsureCapacity(int sizeHint)
    {
        int required = Math.Max(sizeHint, 1);
        if (required > _buffer.Length - _written)
        {
            int newLength = Math.Max(
                _buffer.Length * 2,
                _written + required);
            byte[] replacement = new byte[newLength];
            _buffer.AsSpan(0, _written).CopyTo(replacement);
            _buffer = replacement;
        }
    }
}
