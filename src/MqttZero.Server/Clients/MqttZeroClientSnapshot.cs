namespace MqttZero.Server.Clients;

/// <summary>
/// 客户端某一时刻的只读视图。
/// </summary>
public sealed class MqttZeroClientSnapshot
{
    /// <summary>获取连接身份与传输信息。</summary>
    public required MqttZeroClientConnectionInfo ClientInfo { get; init; }

    /// <summary>
    /// 获取当前生效的订阅数量。
    /// </summary>
    public int SubscriptionCount { get; init; }

    /// <summary>获取当前连接统计。</summary>
    public MqttZeroClientConnectionStatistics Statistics { get; init; } = new();
}
