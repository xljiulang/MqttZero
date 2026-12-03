namespace MqttZero.Server.Routing;

/// <summary>
/// 主题段的比较器。
/// </summary>
internal static class MqttZeroTopicSegmentComparer
{
    /// <summary>
    /// 按无符号字节序比较两个主题段。
    /// </summary>
    /// <param name="x">左侧主题段。</param>
    /// <param name="y">右侧主题段。</param>
    /// <returns>小于、等于或大于零的比较结果。</returns>
    public static int Compare(
        ReadOnlySpan<byte> x,
        ReadOnlySpan<byte> y)
    {
        return x.SequenceCompareTo(y);
    }
}
