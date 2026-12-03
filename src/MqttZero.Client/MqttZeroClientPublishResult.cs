using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 一次发布的确认结果。
/// </summary>
/// <param name="PacketIdentifier">发布使用的报文标识符；QoS 0 为 0。</param>
/// <param name="ReasonCode">Broker 返回的原因码；QoS 0 为 <see cref="MqttReasonCode.Success"/>。</param>
public readonly record struct MqttZeroClientPublishResult(
    ushort PacketIdentifier,
    MqttReasonCode ReasonCode);
