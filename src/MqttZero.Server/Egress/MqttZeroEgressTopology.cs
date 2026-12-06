namespace MqttZero.Server.Egress;

/// <summary>
/// 判断当前 Broker 拓扑是否属于低扇出。
/// </summary>
internal static class MqttZeroEgressTopology
{
    /// <summary>
    /// 判断活动连接数是否不超过两个。
    /// </summary>
    /// <param name="activeConnectionCount">当前活动连接数。</param>
    /// <returns>低扇出时为 <see langword="true"/>。</returns>
    internal static bool IsLowFanout(int activeConnectionCount)
    {
        return activeConnectionCount is > 0 and <= 2;
    }

    /// <summary>
    /// 判断当前连接是否应使用整包单 Span。
    /// </summary>
    /// <param name="allowPacketFragmentation">是否允许报文分片。</param>
    /// <param name="activeConnectionCount">当前活动连接数。</param>
    /// <returns>应使用整包单 Span 时为 <see langword="true"/>。</returns>
    internal static bool ShouldUseWholePacketSpan(
        bool allowPacketFragmentation,
        int activeConnectionCount)
    {
        return allowPacketFragmentation &&
            IsLowFanout(activeConnectionCount);
    }
}
