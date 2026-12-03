using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.Options;
using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为所有 Kestrel IOQueue 提供共享 Block Buffer 池。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolFactory :
    IMemoryPoolFactory<byte>
{
    /// <summary>
    /// 启用实验池的 AppContext 开关。
    /// </summary>
    public const string AppContextSwitchName = "MqttZero.KestrelMemoryPool";

    private readonly MqttZeroKestrelBlockBufferPool _buffers;
    private readonly int _arrayCount;
    private readonly int _blockSize;
    private readonly long _maxCachedCapacityBytes;

    /// <summary>
    /// 初始化 Kestrel Block Buffer Factory。
    /// </summary>
    /// <param name="options">块大小与缓存块数选项。</param>
    public MqttZeroKestrelMemoryPoolFactory(
        IOptions<MqttZeroKestrelMemoryPoolOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        MqttZeroKestrelMemoryPoolOptions value =
            options.Value ?? throw new ArgumentNullException(nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            value.MaxCachedBlockCount);
        _blockSize = ValidateBlockSize(value.BlockSizeBytes);
        _arrayCount = value.MaxCachedBlockCount;
        _maxCachedCapacityBytes = (long)_blockSize * _arrayCount;
        _buffers = new MqttZeroKestrelBlockBufferPool(
            _arrayCount,
            _blockSize);
    }

    /// <summary>
    /// 获取缓存块数上限对应的字节数。
    /// </summary>
    internal long MaxCachedCapacityBytes => _maxCachedCapacityBytes;

    /// <summary>
    /// 获取自动计算的固定缓存 Buffer 数。
    /// </summary>
    public int ArrayCountForTest => _arrayCount;

    /// <summary>
    /// 获取固定块大小。
    /// </summary>
    public int BlockSize => _blockSize;

    /// <summary>
    /// 创建使用共享 Buffer 池的 Kestrel wrapper。
    /// </summary>
    /// <param name="options">所有者选项。</param>
    /// <returns>Kestrel MemoryPool wrapper。</returns>
    public MemoryPool<byte> Create(MemoryPoolOptions? options = null)
    {
        return new MqttZeroKestrelBlockMemoryPool(
            _buffers,
            _arrayCount);
    }

    /// <summary>
    /// 校验块大小。
    /// </summary>
    /// <param name="blockSizeBytes">块大小。</param>
    /// <returns>校验通过的块大小。</returns>
    private static int ValidateBlockSize(int blockSizeBytes)
    {
        const int minimumBlockSize = 1024;
        const int maximumBlockSize = 1024 * 1024;
        if (blockSizeBytes < minimumBlockSize ||
            blockSizeBytes > maximumBlockSize ||
            (blockSizeBytes & (blockSizeBytes - 1)) != 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(blockSizeBytes),
                blockSizeBytes,
                "MqttZeroKestrelMemoryPoolOptions.BlockSizeBytes must be a power of two between 1024 and 1048576.");
        }

        return blockSizeBytes;
    }
}
