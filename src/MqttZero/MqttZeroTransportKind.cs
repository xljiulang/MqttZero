namespace MqttZero;

/// <summary>
/// MQTT 连接使用的传输类型。
/// </summary>
public enum MqttZeroTransportKind
{
    /// <summary>明文 TCP。</summary>
    Tcp = 0,

    /// <summary>TLS TCP。</summary>
    TcpTls = 1,

    /// <summary>明文 WebSocket。</summary>
    WebSocket = 2,

    /// <summary>TLS WebSocket。</summary>
    WebSocketTls = 3,

    /// <summary>由自定义传输提供。</summary>
    Custom = 4
}
