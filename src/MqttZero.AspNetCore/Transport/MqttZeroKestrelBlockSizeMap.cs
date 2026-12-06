using System.Numerics;
using System.Runtime.CompilerServices;

namespace MqttZero.AspNetCore.Transport;

/// <summary>
/// 定义固定 Kestrel 缓冲块尺寸并完成 O(1) 桶映射。
/// </summary>
internal static class MqttZeroKestrelBlockSizeMap
{
    private const int MinimumBucketLog2 = 10;

    /// <summary>最小缓冲块大小。</summary>
    internal const int MinimumBufferSize = 1 << MinimumBucketLog2;

    /// <summary>最大缓冲块大小。</summary>
    internal const int MaximumBufferSize = 128 * 1024;

    /// <summary>固定桶尺寸。</summary>
    internal static ReadOnlySpan<int> BucketSizes =>
    [
        1024,
        2048,
        4096,
        8192,
        16384,
        32768,
        65536,
        131072
    ];

    /// <summary>单个 Partition 全部桶的字节容量。</summary>
    internal static long TotalBucketBytes => 2L * MaximumBufferSize - MinimumBufferSize;

    /// <summary>
    /// 获取能够容纳请求大小的最小桶索引。
    /// </summary>
    /// <param name="size">请求大小。</param>
    /// <returns>桶索引。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int GetBucketIndex(int size)
    {
        if (size <= MinimumBufferSize)
        {
            return 0;
        }

        return BitOperations.Log2((uint)(size - 1)) -
            (MinimumBucketLog2 - 1);
    }
}
