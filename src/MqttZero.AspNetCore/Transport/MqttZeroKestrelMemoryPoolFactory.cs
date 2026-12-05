using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.Options;
using System.Buffers;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 为所有 Kestrel IOQueue 提供进程级共享缓冲池。
/// </summary>
internal sealed class MqttZeroKestrelMemoryPoolFactory :
    IMemoryPoolFactory<byte>
{
    /// <summary>
    /// 启用实验池的 AppContext 开关。
    /// </summary>
    public const string AppContextSwitchName = "MqttZero.KestrelMemoryPool";

    private const int MaximumOwnerCacheCapacity = 4096;

    private readonly MqttZeroKestrelBlockBufferPool _buffers;
    private readonly int _ownerCacheCapacity;

    /// <summary>
    /// 初始化 Kestrel MemoryPool Factory。
    /// </summary>
    /// <param name="options">最大块大小选项。</param>
    public MqttZeroKestrelMemoryPoolFactory(
        IOptions<MqttZeroKestrelMemoryPoolOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        MqttZeroKestrelMemoryPoolOptions value =
            options.Value ?? throw new ArgumentNullException(nameof(options));
        MqttZeroKestrelPoolLayout layout =
            MqttZeroKestrelPoolLayout.Create(value.MaxBufferSizeBytes);
        _buffers = MqttZeroKestrelPoolHolder.GetOrCreate(layout);
        int totalBucketCapacity = checked(
            layout.BucketSizes.Length *
            layout.PartitionCount *
            MqttZeroKestrelPoolLayout.BlocksPerPartition);
        _ownerCacheCapacity = Math.Clamp(
            totalBucketCapacity,
            1,
            MaximumOwnerCacheCapacity);
    }

    /// <summary>
    /// 获取有效最大块大小。
    /// </summary>
    internal int MaxBufferSize => _buffers.MaxBufferSize;

    /// <summary>
    /// 获取 CPU Partition 数。
    /// </summary>
    internal int PartitionCount => _buffers.Layout.PartitionCount;

    /// <summary>
    /// 获取桶尺寸。
    /// </summary>
    internal int[] BucketSizes => _buffers.Layout.BucketSizes;

    /// <summary>
    /// 获取进程级底层池。
    /// </summary>
    internal MqttZeroKestrelBlockBufferPool BufferPool => _buffers;

    /// <summary>
    /// 创建共享进程级缓冲池的 Kestrel 包装器。
    /// </summary>
    /// <param name="options">所有者选项。</param>
    /// <returns>Kestrel MemoryPool 包装器。</returns>
    public MemoryPool<byte> Create(MemoryPoolOptions? options = null)
    {
        return new MqttZeroKestrelBlockMemoryPool(
            _buffers,
            _ownerCacheCapacity);
    }
}
