namespace MqttZero.Client.Transport;

/// <summary>
/// 传输类型。
/// </summary>
public enum MqttZeroClientTransportKind
{
    /// <summary>明文 TCP。</summary>
    Tcp = 0,

    /// <summary>TLS TCP。</summary>
    Tls = 1,

    /// <summary>明文 WebSocket。</summary>
    WebSocket = 2,

    /// <summary>TLS WebSocket。</summary>
    WebSocketTls = 3,

    /// <summary>由自定义传输提供。</summary>
    Custom = 4
}
