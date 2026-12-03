namespace MqttZero.Protocol;

/// <summary>
/// MQTT 5 增强认证交换报文。
/// </summary>
internal sealed class MqttAuthPacket : MqttPacket
{
    /// <inheritdoc />
    public override MqttPacketType PacketType
    {
        get
        {
            return MqttPacketType.Auth;
        }
    }
}
