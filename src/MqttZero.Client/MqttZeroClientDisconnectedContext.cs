using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 客户端连接断开事件。
/// </summary>
public sealed class MqttZeroClientDisconnectedContext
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

    /// <summary>获取断开前是否恢复了已有会话。</summary>
    public bool SessionPresent { get; init; }

    /// <summary>获取是否为客户端主动优雅断开。</summary>
    public bool WasGraceful { get; init; }

    /// <summary>获取断开原因。</summary>
    public required string Reason { get; init; }

    /// <summary>获取导致断开的异常；主动断开时为 null。</summary>
    public Exception? Exception { get; init; }

    /// <summary>获取断开后的客户端状态。</summary>
    public required MqttZeroClientState State { get; init; }
}
