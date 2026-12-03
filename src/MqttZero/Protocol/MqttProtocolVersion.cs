namespace MqttZero.Protocol;

/// <summary>
/// MQTTZero 支持的 MQTT 协议版本。
/// </summary>
public enum MqttProtocolVersion : byte
{
    /// <summary>MQTT 3.1.1 协议版本。</summary>
    V311 = 4,

    /// <summary>MQTT 5.0.0 协议版本。</summary>
    V500 = 5
}
