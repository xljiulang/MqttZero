using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 主动断开连接时发送的 DISCONNECT 参数。
/// </summary>
public sealed class MqttZeroClientDisconnectOptions
{
    /// <summary>
    /// 获取或设置断开原因码。
    /// </summary>
    public MqttReasonCode ReasonCode { get; init; } = MqttReasonCode.Success;

    /// <summary>
    /// 获取或设置原因字符串；仅 MQTT 5.0 使用。
    /// </summary>
    public string? ReasonString { get; init; }

    /// <summary>
    /// 获取或设置会话过期覆盖值；仅 MQTT 5.0 使用。
    /// </summary>
    public TimeSpan? SessionExpiryInterval { get; init; }

    /// <summary>
    /// 获取或设置用户属性；仅 MQTT 5.0 使用。
    /// </summary>
    public IReadOnlyList<MqttUserProperty> UserProperties { get; init; } = [];
}
