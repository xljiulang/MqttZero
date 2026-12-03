using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 客户端连接建立事件。
/// </summary>
public sealed class MqttZeroClientConnectedContext
{
    /// <summary>获取客户端实例。</summary>
    public required IMqttZeroClient Client { get; init; }

    /// <summary>获取客户端注册名。</summary>
    public required string ClientName { get; init; }

    /// <summary>获取客户端标识。</summary>
    public required string ClientId { get; init; }

    /// <summary>获取 Broker 端点。</summary>
    public required Uri EndPoint { get; init; }

    /// <summary>获取协议版本。</summary>
    public required MqttProtocolVersion ProtocolVersion { get; init; }

    /// <summary>获取 Broker 是否恢复了已有会话。</summary>
    public bool SessionPresent { get; init; }
}
