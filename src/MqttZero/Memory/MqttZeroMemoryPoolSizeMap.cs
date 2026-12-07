using System.Numerics;

namespace MqttZero.Memory;

/// <summary>
/// 把请求长度映射到 2 的幂尺寸桶。
/// </summary>
internal static class MqttZeroMemoryPoolSizeMap
{
    /// <summary>
    /// 获取指定长度对应的桶索引。
    /// </summary>
    /// <param name="bucketSizes">按升序排列的桶尺寸。</param>
    /// <param name="minimumBucketSize">最小桶尺寸。</param>
    /// <param name="length">请求长度。</param>
    /// <returns>桶索引；超过最大桶时返回最后一个索引。</returns>
    internal static int GetBucketIndex(
        int[] bucketSizes,
        int minimumBucketSize,
        int length)
    {
        ArgumentNullException.ThrowIfNull(bucketSizes);
        if (length <= minimumBucketSize)
        {
            return 0;
        }

        int minimumLog2 = BitOperations.Log2((uint)minimumBucketSize);
        int index =
            32 -
            BitOperations.LeadingZeroCount((uint)(length - 1)) -
            minimumLog2;
        return index >= bucketSizes.Length
            ? bucketSizes.Length - 1
            : index;
    }
}
