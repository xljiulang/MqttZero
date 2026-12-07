namespace MqttZero.AspNetCore;

/// <summary>
/// MQTTZero 监听端点配置。
/// </summary>
public sealed class MqttZeroEndpointOptions
{
    /// <summary>
    /// 获取已受理套接字的选项。
    /// </summary>
    public MqttZeroAcceptedSocketOptions AcceptedSockets { get; } = new();
}
