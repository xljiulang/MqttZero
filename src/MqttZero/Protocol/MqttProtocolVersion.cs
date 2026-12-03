namespace MqttZero.Protocol;

/// <summary>
/// MQTTZero 支持的 MQTT 协议版本。
/// </summary>
public enum MqttProtocolVersion : byte
{
    /// <summary>
    /// 尚未确定的协议版本；仅用于连接建立前探测 CONNECT，不能用于编码。
    /// </summary>
    Unknown = 0,

    /// <summary>MQTT 3.1.1 协议版本。</summary>
    V311 = 4,

    /// <summary>MQTT 5.0.0 协议版本。</summary>
    V500 = 5
}
