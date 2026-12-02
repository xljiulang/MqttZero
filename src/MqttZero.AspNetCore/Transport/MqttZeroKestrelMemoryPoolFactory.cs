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
    private readonly long _idleCacheCapacityBytes;

    /// <summary>
    /// 初始化 Kestrel Block Buffer Factory。
    /// </summary>
    /// <param name="options">缓存预算选项。</param>
    public MqttZeroKestrelMemoryPoolFactory(
        IOptions<MqttZeroKestrelMemoryPoolOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        MqttZeroKestrelMemoryPoolOptions value =
            options.Value ?? throw new ArgumentNullException(nameof(options));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            value.IdleCacheCapacityBytes);
        _idleCacheCapacityBytes = value.IdleCacheCapacityBytes;
        _arrayCount = CalculateArrayCount(
            _idleCacheCapacityBytes);
        _buffers = new MqttZeroKestrelBlockBufferPool(_arrayCount);
    }

    /// <summary>
    /// 获取配置的空闲缓存容量。
    /// </summary>
    public long IdleCacheCapacityBytes => _idleCacheCapacityBytes;

    /// <summary>
    /// 获取自动计算的固定缓存 Buffer 数。
    /// </summary>
    public int ArrayCountForTest => _arrayCount;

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
    /// 将空闲缓存字节数换算为固定 8 KiB buffer 数。
    /// </summary>
    /// <param name="idleCacheCapacityBytes">空闲缓存容量。</param>
    /// <returns>固定 buffer 数。</returns>
    public static int CalculateArrayCount(long idleCacheCapacityBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            idleCacheCapacityBytes);
        long count =
            (idleCacheCapacityBytes +
                MqttZeroKestrelBlockBufferBucket.BlockSize - 1) /
            MqttZeroKestrelBlockBufferBucket.BlockSize;
        return checked((int)count);
    }
}
