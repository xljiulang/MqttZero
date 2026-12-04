using System.Buffers;

namespace MqttZero.Protocol;

/// <summary>
/// 属性线上布局表，供读写、跳过与长度计算共用。
/// </summary>
internal static class Mqtt5PropertyLayout
{
    /// <summary>
    /// 获取一个 MQTT 5 属性标识符的线上形状。
    /// </summary>
    public static Mqtt5PropertyShape GetShape(byte identifier)
    {
        return identifier switch
        {
            Mqtt5PropertyId.PayloadFormatIndicator or
                Mqtt5PropertyId.RequestProblemInformation or
                Mqtt5PropertyId.RequestResponseInformation or
                Mqtt5PropertyId.MaximumQos or
                Mqtt5PropertyId.RetainAvailable or
                Mqtt5PropertyId.WildcardSubscriptionAvailable or
                Mqtt5PropertyId.SubscriptionIdentifierAvailable or
                Mqtt5PropertyId.SharedSubscriptionAvailable =>
                Mqtt5PropertyShape.Byte,
            Mqtt5PropertyId.ServerKeepAlive or
                Mqtt5PropertyId.ReceiveMaximum or
                Mqtt5PropertyId.TopicAliasMaximum or
                Mqtt5PropertyId.TopicAlias =>
                Mqtt5PropertyShape.TwoByte,
            Mqtt5PropertyId.MessageExpiryInterval or
                Mqtt5PropertyId.SessionExpiryInterval or
                Mqtt5PropertyId.WillDelayInterval or
                Mqtt5PropertyId.MaximumPacketSize =>
                Mqtt5PropertyShape.FourByte,
            Mqtt5PropertyId.SubscriptionIdentifier =>
                Mqtt5PropertyShape.VariableByteInteger,
            Mqtt5PropertyId.CorrelationData or
                Mqtt5PropertyId.AuthenticationData or
                Mqtt5PropertyId.ContentType or
                Mqtt5PropertyId.ResponseTopic or
                Mqtt5PropertyId.AssignedClientIdentifier or
                Mqtt5PropertyId.AuthenticationMethod or
                Mqtt5PropertyId.ResponseInformation or
                Mqtt5PropertyId.ServerReference or
                Mqtt5PropertyId.ReasonString =>
                Mqtt5PropertyShape.Binary,
            Mqtt5PropertyId.UserProperty =>
                Mqtt5PropertyShape.BinaryPair,
            _ => Mqtt5PropertyShape.Unknown
        };
    }

    /// <summary>
    /// 从序列读取器跳过一段已编码的属性值。
    /// </summary>
    /// <param name="identifier">The property identifier.</param>
    /// <param name="reader">The property body reader.</param>
    /// <returns><see langword="true"/> when the value was skipped.</returns>
    public static bool TrySkip(byte identifier, ref SequenceReader<byte> reader)
    {
        switch (GetShape(identifier))
        {
            case Mqtt5PropertyShape.Byte:
                return MqttZeroWireFormat.TryAdvance(ref reader, 1);
            case Mqtt5PropertyShape.TwoByte:
                return MqttZeroWireFormat.TryAdvance(ref reader, 2);
            case Mqtt5PropertyShape.FourByte:
                return MqttZeroWireFormat.TryAdvance(ref reader, 4);
            case Mqtt5PropertyShape.VariableByteInteger:
                return MqttZeroWireFormat.TryReadVariableByteInteger(
                    ref reader,
                    out _);
            case Mqtt5PropertyShape.Binary:
                return MqttZeroWireFormat.TrySkipBinary(ref reader);
            case Mqtt5PropertyShape.BinaryPair:
                return MqttZeroWireFormat.TrySkipBinary(ref reader) &&
                    MqttZeroWireFormat.TrySkipBinary(ref reader);
            default:
                return false;
        }
    }

}
