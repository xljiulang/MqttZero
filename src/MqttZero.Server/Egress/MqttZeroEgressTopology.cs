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
}
