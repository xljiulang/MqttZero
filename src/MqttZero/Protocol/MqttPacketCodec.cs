using System.Buffers;
using System.Buffers.Binary;

namespace MqttZero.Protocol;

/// <summary>
/// MQTT 报文的统一解码与编码入口，按报文族拆成多个分部文件。
/// </summary>
internal static partial class MqttPacketCodec
{
    /// <summary>
    /// 从首个固定头字节尝试读取 MQTT 报文类型。
    /// </summary>
    /// <param name="sequence">至少需要包含固定头首字节。</param>
    /// <param name="packetType">成功时的报文类型。</param>
    /// <returns>序列非空时为 <see langword="true"/>。</returns>
    internal static bool TryGetPacketType(
        in ReadOnlySequence<byte> sequence,
        out MqttPacketType packetType)
    {
        packetType = default;
        if (sequence.IsEmpty)
        {
            return false;
        }

        packetType = GetPacketType(sequence.Slice(0, 1).FirstSpan[0]);
        return true;
    }

    /// <summary>
    /// 从 MQTT 固定头的首字节读取报文类型。
    /// </summary>
    /// <param name="firstByte">MQTT 固定头的首字节。</param>
    /// <returns>报文类型。</returns>
    internal static MqttPacketType GetPacketType(byte firstByte)
    {
        return (MqttPacketType)(firstByte >> 4);
    }

    /// <summary>
    /// 尝试按指定协议版本从序列中解码一个 MQTT 报文。
    /// </summary>
    /// <param name="sequence">The input byte sequence.</param>
    /// <param name="version">连接使用的协议版本；CONNECT 会自行探测。</param>
    /// <param name="packet">The decoded packet when successful.</param>
    /// <param name="consumed">The number of bytes consumed by the packet.</param>
    /// <returns><see langword="true"/> when a complete supported packet was decoded.</returns>
    public static bool TryDecode(
        in ReadOnlySequence<byte> sequence,
        MqttProtocolVersion version,
        out MqttPacket? packet,
        out long consumed)
    {
        packet = null;
        consumed = 0;

        if (sequence.IsEmpty)
        {
            return false;
        }

        SequenceReader<byte> reader = new(sequence);
        if (!reader.TryRead(out byte firstByte))
        {
            return false;
        }

        if (!MqttZeroWireFormat.TryReadVariableByteInteger(ref reader, out int remainingLength) || remainingLength < 0)
        {
            return false;
        }

        if (reader.Remaining < remainingLength)
        {
            return false;
        }

        ReadOnlySequence<byte> body = sequence.Slice(reader.Position, remainingLength);
        SequenceReader<byte> bodyReader = new(body);
        if (!TryGetPacketType(sequence, out MqttPacketType packetType))
        {
            return false;
        }
        if (version == MqttProtocolVersion.Unknown &&
            packetType != MqttPacketType.Connect)
        {
            return false;
        }

        bool success = packetType switch
        {
            MqttPacketType.Connect => TryDecodeConnect(firstByte, ref bodyReader, out packet),
            MqttPacketType.ConnAck => TryDecodeConnAck(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.Publish => TryDecodePublish(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.PubAck => TryDecodePubAck(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.PubRec => TryDecodePubRec(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.PubRel => TryDecodePubRel(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.PubComp => TryDecodePubComp(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.Subscribe => TryDecodeSubscribe(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.SubAck => TryDecodeSubAck(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.Unsubscribe => TryDecodeUnsubscribe(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.UnsubAck => TryDecodeUnsubAck(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.PingReq => TryDecodePingReq(firstByte, ref bodyReader, out packet),
            MqttPacketType.PingResp => TryDecodePingResp(firstByte, ref bodyReader, out packet),
            MqttPacketType.Disconnect => TryDecodeDisconnect(firstByte, version, ref bodyReader, out packet),
            MqttPacketType.Auth => TryDecodeAuth(firstByte, ref bodyReader, out packet),
            _ => false
        };

        if (!success)
        {
            packet = null;
            return false;
        }

        consumed = reader.Consumed + remainingLength;
        return true;
    }

    /// <summary>
    /// 尝试计算序列中首个 MQTT 报文的编码总长度。
    /// </summary>
    /// <param name="sequence">The input byte sequence.</param>
    /// <param name="packetLength">The total packet length when the fixed header is available.</param>
    /// <param name="complete">Whether the entire packet is present.</param>
    /// <returns><see langword="true"/> when the variable-length header could be read.</returns>
    public static bool TryGetPacketLength(
        in ReadOnlySequence<byte> sequence,
        out long packetLength,
        out bool complete)
    {
        packetLength = 0;
        complete = false;
        if (sequence.IsEmpty)
        {
            return false;
        }

        SequenceReader<byte> reader = new(sequence);
        _ = reader.TryRead(out _);
        if (!MqttZeroWireFormat.TryReadVariableByteInteger(ref reader, out int remainingLength))
        {
            return false;
        }

        packetLength = reader.Consumed + remainingLength;
        complete = reader.Remaining >= remainingLength;
        return true;
    }

    /// <summary>
    /// 计算一个 MQTT 报文的编码总长度，不创建临时缓冲或复制 Payload。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="version">目标协议版本。</param>
    /// <returns>编码后的总字节数。</returns>
    public static int GetEncodedLength(
        MqttPacket packet,
        MqttProtocolVersion version)
    {
        ArgumentNullException.ThrowIfNull(packet);
        if (version == MqttProtocolVersion.Unknown)
        {
            throw new ArgumentException(
                "The MQTT protocol version must be known when encoding.",
                nameof(version));
        }

        int bodyLength = packet switch
        {
            MqttConnectPacket connectPacket =>
                GetConnectBodyLength(connectPacket, version),
            MqttConnAckPacket connAckPacket =>
                GetConnAckBodyLength(connAckPacket, version),
            MqttPublishPacket publishPacket =>
                GetPublishBodyLength(publishPacket, version),
            MqttPubAckPacket pubAckPacket =>
                GetAcknowledgementBodyLength(
                    pubAckPacket.ReasonCode,
                    pubAckPacket.ReasonString,
                    pubAckPacket.UserProperties,
                    version),
            MqttPubRecPacket pubRecPacket =>
                GetAcknowledgementBodyLength(
                    pubRecPacket.ReasonCode,
                    pubRecPacket.ReasonString,
                    pubRecPacket.UserProperties,
                    version),
            MqttPubRelPacket pubRelPacket =>
                GetAcknowledgementBodyLength(
                    pubRelPacket.ReasonCode,
                    pubRelPacket.ReasonString,
                    pubRelPacket.UserProperties,
                    version),
            MqttPubCompPacket pubCompPacket =>
                GetAcknowledgementBodyLength(
                    pubCompPacket.ReasonCode,
                    pubCompPacket.ReasonString,
                    pubCompPacket.UserProperties,
                    version),
            MqttSubscribePacket subscribePacket =>
                GetSubscribeBodyLength(subscribePacket, version),
            MqttSubAckPacket subAckPacket =>
                GetSubAckBodyLength(subAckPacket, version),
            MqttUnsubscribePacket unsubscribePacket =>
                GetUnsubscribeBodyLength(unsubscribePacket, version),
            MqttUnsubAckPacket unsubAckPacket =>
                GetUnsubAckBodyLength(unsubAckPacket, version),
            MqttPingReqPacket or MqttPingRespPacket => 0,
            MqttDisconnectPacket disconnectPacket =>
                GetDisconnectBodyLength(disconnectPacket, version),
            _ => throw new NotSupportedException(
                $"Packet type '{packet.PacketType}' is not supported.")
        };
        return 1 +
            MqttZeroWireFormat.GetVariableByteIntegerSize(bodyLength) +
            bodyLength;
    }

    /// <summary>
    /// 把一个 MQTT 报文按指定协议版本编码到缓冲写入器。
    /// </summary>
    /// <param name="packet">The packet to encode.</param>
    /// <param name="version">目标协议版本。</param>
    /// <param name="writer">The destination buffer writer.</param>
    /// <exception cref="ArgumentNullException">Thrown when arguments are null.</exception>
    /// <exception cref="NotSupportedException">Thrown for unsupported packet types.</exception>
    public static void Encode(
        MqttPacket packet,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(writer);
        if (version == MqttProtocolVersion.Unknown)
        {
            throw new ArgumentException(
                "The MQTT protocol version must be known when encoding.",
                nameof(version));
        }

        switch (packet)
        {
            case MqttConnectPacket connectPacket:
                EncodeConnect(connectPacket, version, writer);
                break;
            case MqttConnAckPacket connAckPacket:
                EncodeConnAck(connAckPacket, version, writer);
                break;
            case MqttPublishPacket publishPacket:
                EncodePublish(publishPacket, version, writer);
                break;
            case MqttPubAckPacket pubAckPacket:
                EncodePubAck(pubAckPacket, version, writer);
                break;
            case MqttPubRecPacket pubRecPacket:
                EncodeAcknowledgement(
                    MqttPacketHeader.GetFirstByte(MqttPacketType.PubRec),
                    pubRecPacket.PacketIdentifier,
                    pubRecPacket.ReasonCode,
                    pubRecPacket.ReasonString,
                    pubRecPacket.UserProperties,
                    version,
                    writer);
                break;
            case MqttPubRelPacket pubRelPacket:
                EncodeAcknowledgement(
                    MqttPacketHeader.GetFirstByte(MqttPacketType.PubRel),
                    pubRelPacket.PacketIdentifier,
                    pubRelPacket.ReasonCode,
                    pubRelPacket.ReasonString,
                    pubRelPacket.UserProperties,
                    version,
                    writer);
                break;
            case MqttPubCompPacket pubCompPacket:
                EncodeAcknowledgement(
                    MqttPacketHeader.GetFirstByte(MqttPacketType.PubComp),
                    pubCompPacket.PacketIdentifier,
                    pubCompPacket.ReasonCode,
                    pubCompPacket.ReasonString,
                    pubCompPacket.UserProperties,
                    version,
                    writer);
                break;
            case MqttSubscribePacket subscribePacket:
                EncodeSubscribe(subscribePacket, version, writer);
                break;
            case MqttSubAckPacket subAckPacket:
                EncodeSubAck(subAckPacket, version, writer);
                break;
            case MqttUnsubscribePacket unsubscribePacket:
                EncodeUnsubscribe(unsubscribePacket, version, writer);
                break;
            case MqttUnsubAckPacket unsubAckPacket:
                EncodeUnsubAck(unsubAckPacket, version, writer);
                break;
            case MqttPingReqPacket:
                EncodeEmptyPacket(MqttPacketType.PingReq, writer);
                break;
            case MqttPingRespPacket:
                EncodeEmptyPacket(MqttPacketType.PingResp, writer);
                break;
            case MqttDisconnectPacket disconnectPacket:
                EncodeDisconnect(disconnectPacket, version, writer);
                break;
            default:
                throw new NotSupportedException($"Packet type '{packet.PacketType}' is not supported.");
        }
    }

    /// <summary>
    /// 计算 CONNECT 正文字节数。
    /// </summary>
    private static int GetConnectBodyLength(
        MqttConnectPacket packet,
        MqttProtocolVersion version)
    {
        int connectPropertiesLength = version.SupportsProperties()
            ? Mqtt5PropertyWriter.GetConnectPropertiesLength(packet)
            : 0;
        int willPropertiesLength = packet.HasWill &&
            version.SupportsProperties()
            ? Mqtt5PropertyWriter.GetWillPropertiesLength(packet)
            : 0;
        int bodyLength = 10 +
            (version.SupportsProperties()
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      connectPropertiesLength) +
                  connectPropertiesLength
                : 0) +
            2 +
            (int)packet.ClientId.Length;
        if (packet.HasWill)
        {
            bodyLength +=
                (version.SupportsProperties()
                    ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                          willPropertiesLength) +
                      willPropertiesLength
                    : 0) +
                2 +
                (int)packet.WillTopic.Length +
                2 +
                (int)packet.WillPayload.Length;
        }

        if (packet.HasUserName)
        {
            bodyLength += 2 + (int)packet.UserName.Length;
        }

        if (packet.HasPassword)
        {
            bodyLength += 2 + (int)packet.Password.Length;
        }

        return bodyLength;
    }

    /// <summary>
    /// 计算 CONNACK 正文字节数。
    /// </summary>
    private static int GetConnAckBodyLength(
        MqttConnAckPacket packet,
        MqttProtocolVersion version)
    {
        if (!version.SupportsProperties())
        {
            return 2;
        }

        int propertiesLength =
            Mqtt5PropertyWriter.GetConnAckPropertiesLength(packet);
        return 2 +
            MqttZeroWireFormat.GetVariableByteIntegerSize(propertiesLength) +
            propertiesLength;
    }

    /// <summary>
    /// 计算 PUBLISH 正文字节数。
    /// </summary>
    private static int GetPublishBodyLength(
        MqttPublishPacket packet,
        MqttProtocolVersion version)
    {
        int propertiesLength = version.SupportsProperties()
            ? Mqtt5PropertyWriter.GetPublishPropertiesLength(packet)
            : 0;
        return 2 +
            (int)packet.TopicName.Length +
            (packet.QualityOfServiceLevel ==
                MqttQualityOfServiceLevel.AtMostOnce
                    ? 0
                    : 2) +
            (version.SupportsProperties()
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      propertiesLength) +
                  propertiesLength
                : 0) +
            (int)packet.Payload.Length;
    }

    /// <summary>
    /// 计算单标识符确认报文正文字节数。
    /// </summary>
    private static int GetAcknowledgementBodyLength(
        MqttReasonCode reasonCode,
        string? reasonString,
        IReadOnlyList<MqttUserProperty> userProperties,
        MqttProtocolVersion version)
    {
        if (!version.SupportsReasonCodes())
        {
            return 2;
        }

        int propertiesLength =
            Mqtt5PropertyWriter.GetReasonPropertiesLength(
                reasonString,
                userProperties);
        bool includeReason =
            reasonCode != MqttReasonCode.Success ||
            propertiesLength > 0;
        return includeReason
            ? 3 +
                MqttZeroWireFormat.GetVariableByteIntegerSize(
                    propertiesLength) +
                propertiesLength
            : 2;
    }

    /// <summary>
    /// 计算 SUBSCRIBE 正文字节数。
    /// </summary>
    private static int GetSubscribeBodyLength(
        MqttSubscribePacket packet,
        MqttProtocolVersion version)
    {
        int propertiesLength = version.SupportsProperties()
            ? Mqtt5PropertyWriter.GetSubscribePropertiesLength(packet)
            : 0;
        int bodyLength = 2 +
            (version.SupportsProperties()
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      propertiesLength) +
                  propertiesLength
                : 0);
        foreach (MqttSubscriptionRequest subscription in packet.Subscriptions)
        {
            bodyLength +=
                2 +
                (int)subscription.TopicFilter.Length +
                1;
        }

        return bodyLength;
    }

    /// <summary>
    /// 计算 SUBACK 正文字节数。
    /// </summary>
    private static int GetSubAckBodyLength(
        MqttSubAckPacket packet,
        MqttProtocolVersion version)
    {
        if (!version.SupportsProperties())
        {
            return 2 + packet.ReasonCodes.Length;
        }

        int propertiesLength =
            Mqtt5PropertyWriter.GetReasonPropertiesLength(
                packet.ReasonString,
                packet.UserProperties);
        return 2 +
            MqttZeroWireFormat.GetVariableByteIntegerSize(propertiesLength) +
            propertiesLength +
            packet.ReasonCodes.Length;
    }

    /// <summary>
    /// 计算 UNSUBSCRIBE 正文字节数。
    /// </summary>
    private static int GetUnsubscribeBodyLength(
        MqttUnsubscribePacket packet,
        MqttProtocolVersion version)
    {
        int propertiesLength = version.SupportsProperties()
            ? Mqtt5PropertyWriter.GetUnsubscribePropertiesLength(packet)
            : 0;
        int bodyLength = 2 +
            (version.SupportsProperties()
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      propertiesLength) +
                  propertiesLength
                : 0);
        foreach (ReadOnlySequence<byte> topicFilter in packet.TopicFilters)
        {
            bodyLength += 2 + (int)topicFilter.Length;
        }

        return bodyLength;
    }

    /// <summary>
    /// 计算 UNSUBACK 正文字节数。
    /// </summary>
    private static int GetUnsubAckBodyLength(
        MqttUnsubAckPacket packet,
        MqttProtocolVersion version)
    {
        if (!version.SupportsProperties())
        {
            return 2;
        }

        int propertiesLength =
            Mqtt5PropertyWriter.GetReasonPropertiesLength(
                packet.ReasonString,
                packet.UserProperties);
        return 2 +
            MqttZeroWireFormat.GetVariableByteIntegerSize(propertiesLength) +
            propertiesLength +
            packet.ReasonCodes.Length;
    }

    /// <summary>
    /// 计算 DISCONNECT 正文字节数。
    /// </summary>
    private static int GetDisconnectBodyLength(
        MqttDisconnectPacket packet,
        MqttProtocolVersion version)
    {
        if (!version.SupportsReasonCodes())
        {
            return 0;
        }

        int propertiesLength =
            Mqtt5PropertyWriter.GetDisconnectPropertiesLength(packet);
        bool includeDetail =
            packet.ReasonCode != MqttReasonCode.Success ||
            propertiesLength > 0;
        return includeDetail
            ? 1 +
                MqttZeroWireFormat.GetVariableByteIntegerSize(
                    propertiesLength) +
                propertiesLength
            : 0;
    }

}
