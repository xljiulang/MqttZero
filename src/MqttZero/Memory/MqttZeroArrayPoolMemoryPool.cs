using System.Buffers;

namespace MqttZero.Memory;

/// <summary>
/// 把数组池适配为管道所需的 MemoryPool。
/// </summary>
internal sealed class MqttZeroArrayPoolMemoryPool : MemoryPool<byte>
{
    private readonly ArrayPool<byte> _arrayPool;

    /// <summary>
    /// 初始化数组池适配器。
    /// </summary>
    /// <param name="arrayPool">数组池。</param>
    internal MqttZeroArrayPoolMemoryPool(ArrayPool<byte> arrayPool)
    {
        _arrayPool = arrayPool ??
            throw new ArgumentNullException(nameof(arrayPool));
    }

    /// <inheritdoc/>
    public override int MaxBufferSize
    {
        get
        {
            return int.MaxValue;
        }
    }

    /// <inheritdoc/>
    public override IMemoryOwner<byte> Rent(int size = -1)
    {
        int minimumLength = size < 0
            ? 4096
            : Math.Max(size, 1);
        return new Owner(
            _arrayPool,
            _arrayPool.Rent(minimumLength));
    }

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
    }

    /// <summary>
    /// 归还数组池内存的 Owner。
    /// </summary>
    private sealed class Owner : IMemoryOwner<byte>
    {
        private ArrayPool<byte>? _arrayPool;
        private byte[]? _buffer;

        /// <summary>
        /// 初始化数组 Owner。
        /// </summary>
        /// <param name="arrayPool">数组池。</param>
        /// <param name="buffer">缓冲区。</param>
        internal Owner(ArrayPool<byte> arrayPool, byte[] buffer)
        {
            _arrayPool = arrayPool;
            _buffer = buffer;
        }

        /// <summary>
        /// 获取底层内存。
        /// </summary>
        public Memory<byte> Memory
        {
            get
            {
                byte[]? buffer = _buffer;
                ObjectDisposedException.ThrowIf(buffer is null, this);
                return new Memory<byte>(buffer);
            }
        }

        /// <summary>
        /// 归还底层数组。
        /// </summary>
        public void Dispose()
        {
            byte[]? buffer = _buffer;
            ArrayPool<byte>? arrayPool = _arrayPool;
            if (buffer != null && arrayPool != null)
            {
                _buffer = null;
                _arrayPool = null;
                arrayPool.Return(buffer);
            }
        }
    }
}
