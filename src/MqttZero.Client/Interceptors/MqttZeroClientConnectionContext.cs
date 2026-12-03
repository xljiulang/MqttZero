using MqttZero.Protocol;

namespace MqttZero.Client.Interceptors;

/// <summary>
/// 连接上下文。
/// </summary>
public sealed class MqttZeroClientConnectionContext
{
    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    public required string ClientName { get; init; }

    /// <summary>
    /// 获取 Broker 端点。
    /// </summary>
    public required Uri EndPoint { get; init; }

    /// <summary>
    /// 获取连接使用的协议版本。
    /// </summary>
    public required MqttProtocolVersion ProtocolVersion { get; init; }
}
