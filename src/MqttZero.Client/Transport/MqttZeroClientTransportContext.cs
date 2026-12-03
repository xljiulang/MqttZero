using MqttZero.Protocol;
using System.Net.WebSockets;

namespace MqttZero.Client.Transport;

/// <summary>
/// 传输建立参数。
/// </summary>
public sealed class MqttZeroClientTransportContext
{
    /// <summary>
    /// 获取 Broker 端点。
    /// </summary>
    public required Uri EndPoint { get; init; }

    /// <summary>
    /// 获取连接使用的协议版本。
    /// </summary>
    public required MqttProtocolVersion ProtocolVersion { get; init; }

    /// <summary>
    /// 获取 TLS 参数。
    /// </summary>
    public MqttZeroClientTlsOptions Tls { get; init; } = new();

    /// <summary>
    /// 获取 WebSocket 连接参数的附加配置回调。
    /// </summary>
    public Action<ClientWebSocketOptions>? ConfigureWebSocket { get; init; }
}
