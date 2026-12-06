using System.Buffers;
using System.Runtime.CompilerServices;

namespace MqttZero.AspNetCore.Transport;

/// <summary>使用进程级固定 128 KiB 缓冲池的 Kestrel MemoryPool。</summary>
internal sealed class MqttZeroKestrelBlockMemoryPool : MemoryPool<byte>
{
    /// <summary>
    /// 获取进程级唯一实例。
    /// </summary>
    internal static new readonly MqttZeroKestrelBlockMemoryPool Shared = new();

    /// <summary>初始化进程级共享实例。</summary>
    private MqttZeroKestrelBlockMemoryPool()
    {
    }

    /// <inheritdoc/>
    public override int MaxBufferSize =>
        MqttZeroKestrelBlockSizeMap.MaximumBufferSize;

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override IMemoryOwner<byte> Rent(int size = -1)
    {
        int effectiveSize = size < 0
            ? MqttZeroKestrelBlockSizeMap.MaximumBufferSize
            : size;
        if (MqttZeroKestrelBlockBufferPool.Shared.TryRent(
            effectiveSize,
            out byte[] buffer))
        {
            return new MqttZeroKestrelBlockOwner(buffer);
        }

        return MemoryPool<byte>.Shared.Rent(effectiveSize);
    }

    /// <inheritdoc/>
    protected override void Dispose(bool disposing)
    {
        // 进程级共享实例不随单个 Kestrel 所有者释放。
    }
}
