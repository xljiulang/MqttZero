using Microsoft.AspNetCore.Connections;
using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为所有 Kestrel IOQueue 提供共享字节数组池。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolFactory :
    IMemoryPoolFactory<byte>,
    IDisposable
{
    /// <summary>
    /// 启用实验池的 AppContext 开关。
    /// </summary>
    public const string AppContextSwitchName = "MqttZero.KestrelMemoryPool";

    /// <summary>
    /// 配置实验块大小的 AppContext 数据键。
    /// </summary>
    public const string AppContextBlockSizeName = "MqttZero.KestrelBlockBytes";

    /// <summary>
    /// 默认 Kestrel 块大小。
    /// </summary>
    public const int DefaultBlockSize = 4096;

    private readonly MqttZeroKestrelByteArrayPool _arrays;
    private readonly int _blockSize;
    private int _disposed;

    /// <summary>
    /// 初始化使用默认块大小的工厂。
    /// </summary>
    public MqttZeroKestrelMemoryPoolFactory()
        : this(DefaultBlockSize)
    {
    }

    /// <summary>
    /// 初始化共享 Kestrel 字节数组池。
    /// </summary>
    /// <param name="blockSize">块大小。</param>
    public MqttZeroKestrelMemoryPoolFactory(int blockSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        if (blockSize is not (4096 or 8192))
        {
            throw new ArgumentOutOfRangeException(
                nameof(blockSize),
                blockSize,
                "The Kestrel block size must be 4096 or 8192 bytes.");
        }

        _blockSize = blockSize;
        _arrays = new MqttZeroKestrelByteArrayPool(blockSize);
    }

    /// <summary>
    /// 获取线程槽和共享桶中的缓存数组数。
    /// </summary>
    public int CachedArrayCountForTest =>
        _arrays.CachedArrayCountForTest;

    /// <summary>
    /// 创建使用共享 ByteArrayPool 的 Kestrel wrapper。
    /// </summary>
    /// <param name="options">所有者选项。</param>
    /// <returns>Kestrel 内存池 wrapper。</returns>
    public MemoryPool<byte> Create(MemoryPoolOptions? options = null)
    {
        ObjectDisposedException.ThrowIf(
            Volatile.Read(ref _disposed) != 0,
            this);
        return new MqttZeroKestrelBlockMemoryPool(
            _arrays,
            _blockSize);
    }

    /// <summary>
    /// 释放共享数组池。
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _arrays.Dispose();
        }
    }
}
