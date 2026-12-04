using System.Buffers;
using System.Buffers.Binary;

namespace MqttZero.Protocol;

/// <summary>
/// MQTT 报文的统一解码与编码入口，按报文族拆成多个分部文件。
/// </summary>
internal static partial class MqttPacketCodec
{
    /// <summary>
    /// 尝试解码 SUBSCRIBE 报文。
    /// </summary>
    /// <param name="firstByte">第一个字节。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="reader">读取器。</param>
    /// <param name="packet">报文。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryDecodeSubscribe(
        byte firstByte,
        MqttProtocolVersion version,
        ref SequenceReader<byte> reader,
        out MqttPacket? packet)
    {
        packet = null;
        if ((firstByte & 0x0F) != 0x02 ||
            !MqttZeroWireFormat.TryReadUInt16(ref reader, out ushort packetIdentifier) ||
            packetIdentifier == 0)
        {
            return false;
        }

        ReadOnlySequence<byte> properties = ReadOnlySequence<byte>.Empty;
        if (version.SupportsProperties() &&
            !TryReadProperties(ref reader, out properties))
        {
            return false;
        }

        List<MqttSubscriptionRequest> subscriptions = [];
        while (reader.Remaining > 0)
        {
            if (!TryReadBinary(ref reader, out ReadOnlySequence<byte> topicFilter) ||
                !reader.TryRead(out byte options) ||
                !MqttZeroProtocolValidator.IsValidTopicFilter(topicFilter))
            {
                return false;
            }

            MqttQualityOfServiceLevel qos = (MqttQualityOfServiceLevel)(options & 0x03);
            byte encodedRetainHandling = (byte)((options >> 4) & 0x03);
            if ((byte)qos > (byte)MqttQualityOfServiceLevel.ExactlyOnce ||
                encodedRetainHandling == 3 ||
                (!version.SupportsSubscriptionOptions() &&
                    (options & 0xFC) != 0))
            {
                return false;
            }

            subscriptions.Add(new MqttSubscriptionRequest
            {
                TopicFilter = topicFilter,
                QualityOfServiceLevel = qos,
                NoLocal = version.SupportsSubscriptionOptions() &&
                    (options & 0x04) != 0,
                RetainAsPublished = version.SupportsSubscriptionOptions() &&
                    (options & 0x08) != 0,
                RetainHandling = version.SupportsSubscriptionOptions()
                    ? (MqttRetainHandling)encodedRetainHandling
                    : MqttRetainHandling.SendAtSubscribe
            });
        }

        packet = new MqttSubscribePacket
        {
            PacketIdentifier = packetIdentifier,
            Subscriptions = subscriptions
        };
        if (version.SupportsProperties() &&
            !Mqtt5PropertyReader.TryReadSubscribe(
                properties,
                (MqttSubscribePacket)packet))
        {
            packet = null;
            return false;
        }

        return subscriptions.Count > 0;
    }

    /// <summary>
    /// 尝试解码 UNSUBSCRIBE 报文。
    /// </summary>
    /// <param name="firstByte">第一个字节。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="reader">读取器。</param>
    /// <param name="packet">报文。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryDecodeUnsubscribe(
        byte firstByte,
        MqttProtocolVersion version,
        ref SequenceReader<byte> reader,
        out MqttPacket? packet)
    {
        packet = null;
        if ((firstByte & 0x0F) != 0x02 ||
            !MqttZeroWireFormat.TryReadUInt16(ref reader, out ushort packetIdentifier) ||
            packetIdentifier == 0)
        {
            return false;
        }

        ReadOnlySequence<byte> properties = ReadOnlySequence<byte>.Empty;
        if (version.SupportsProperties() &&
            !TryReadProperties(ref reader, out properties))
        {
            return false;
        }

        List<ReadOnlySequence<byte>> topicFilters = [];
        while (reader.Remaining > 0)
        {
            if (!TryReadBinary(ref reader, out ReadOnlySequence<byte> topicFilter) ||
                !MqttZeroProtocolValidator.IsValidTopicFilter(topicFilter))
            {
                return false;
            }

            topicFilters.Add(topicFilter);
        }

        packet = new MqttUnsubscribePacket
        {
            PacketIdentifier = packetIdentifier,
            TopicFilters = topicFilters
        };
        return topicFilters.Count > 0 &&
            (!version.SupportsProperties() ||
                Mqtt5PropertyReader.TryReadUnsubscribe(
                    properties,
                    (MqttUnsubscribePacket)packet));
    }

    /// <summary>
    /// 尝试解码 SUBACK 报文。
    /// </summary>
    /// <param name="firstByte">第一个字节。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="reader">读取器。</param>
    /// <param name="packet">报文。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryDecodeSubAck(
        byte firstByte,
        MqttProtocolVersion version,
        ref SequenceReader<byte> reader,
        out MqttPacket? packet)
    {
        packet = null;
        if ((firstByte & 0x0F) != 0 ||
            !MqttZeroWireFormat.TryReadUInt16(ref reader, out ushort packetIdentifier) ||
            packetIdentifier == 0)
        {
            return false;
        }

        ReadOnlySequence<byte> properties = ReadOnlySequence<byte>.Empty;
        if (version.SupportsProperties() &&
            !TryReadProperties(ref reader, out properties))
        {
            return false;
        }

        ReadOnlyMemory<byte> reasonCodes = reader.Sequence
            .Slice(reader.Position, reader.Remaining)
            .ToArray();
        reader.Advance(reader.Remaining);
        packet = new MqttSubAckPacket
        {
            PacketIdentifier = packetIdentifier,
            ReasonCodes = reasonCodes
        };
        bool validReasons = true;
        foreach (byte reasonCode in reasonCodes.Span)
        {
            if (!MqttZeroProtocolValidator.IsValidSubAckReasonCode(reasonCode))
            {
                validReasons = false;
                break;
            }
        }

        return packetIdentifier != 0 &&
            reasonCodes.Length > 0 &&
            validReasons &&
            (!version.SupportsProperties() ||
                (Mqtt5PropertyReader.TryReadReasonProperties(
                    properties,
                    out string? reasonString,
                    out IReadOnlyList<MqttUserProperty> userProperties) &&
                    AssignSubAckProperties(
                        (MqttSubAckPacket)packet,
                        reasonString,
                        userProperties)));
    }

    /// <summary>
    /// 尝试解码 UNSUBACK 报文。
    /// </summary>
    /// <param name="firstByte">第一个字节。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="reader">读取器。</param>
    /// <param name="packet">报文。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryDecodeUnsubAck(
        byte firstByte,
        MqttProtocolVersion version,
        ref SequenceReader<byte> reader,
        out MqttPacket? packet)
    {
        packet = null;
        if ((firstByte & 0x0F) != 0 ||
            !MqttZeroWireFormat.TryReadUInt16(ref reader, out ushort packetIdentifier) ||
            packetIdentifier == 0)
        {
            return false;
        }

        if (!version.SupportsProperties())
        {
            packet = new MqttUnsubAckPacket
            {
                PacketIdentifier = packetIdentifier,
                ReasonCodes = ReadOnlyMemory<byte>.Empty
            };
            return reader.Remaining == 0;
        }

        if (!TryReadProperties(ref reader, out ReadOnlySequence<byte> properties))
        {
            return false;
        }

        ReadOnlyMemory<byte> reasonCodes = reader.UnreadSequence.ToArray();
        reader.Advance(reader.Remaining);
        packet = new MqttUnsubAckPacket
        {
            PacketIdentifier = packetIdentifier,
            ReasonCodes = reasonCodes
        };
        bool validReasons = true;
        foreach (byte reasonCode in reasonCodes.Span)
        {
            if (!MqttZeroProtocolValidator.IsValidUnsubAckReasonCode(reasonCode))
            {
                validReasons = false;
                break;
            }
        }

        return packetIdentifier != 0 &&
            reasonCodes.Length > 0 &&
            validReasons &&
            Mqtt5PropertyReader.TryReadReasonProperties(
                properties,
                out string? reasonString,
                out IReadOnlyList<MqttUserProperty> userProperties) &&
            AssignUnsubAckProperties(
                (MqttUnsubAckPacket)packet,
                reasonString,
                userProperties);
    }

    /// <summary>
    /// 编码订阅。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    private static void EncodeSubscribe(
        MqttSubscribePacket packet,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        if (packet.PacketIdentifier == 0 || packet.Subscriptions.Count == 0)
        {
            throw new ArgumentException("The MQTT SUBSCRIBE packet is invalid.", nameof(packet));
        }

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
            if (!MqttZeroProtocolValidator.IsValidTopicFilter(subscription.TopicFilter))
            {
                throw new ArgumentException(
                    "The MQTT subscription topic filter is invalid.",
                    nameof(packet));
            }

            bodyLength += 2 + (int)subscription.TopicFilter.Length + 1;
        }

        Span<byte> fixedHeader = writer.GetSpan(1 + 4);
        fixedHeader[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.Subscribe);
        int lengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(fixedHeader[1..], bodyLength);
        writer.Advance(1 + lengthBytes);
        WriteUInt16(writer, packet.PacketIdentifier);
        if (version.SupportsProperties())
        {
            Mqtt5PropertyWriter.WriteSubscribeProperties(packet, writer);
        }

        foreach (MqttSubscriptionRequest subscription in packet.Subscriptions)
        {
            WriteUtf8(writer, subscription.TopicFilter);
            byte options = (byte)subscription.QualityOfServiceLevel;
            if (version.SupportsSubscriptionOptions() && subscription.NoLocal)
            {
                options |= 0x04;
            }

            if (version.SupportsSubscriptionOptions() &&
                subscription.RetainAsPublished)
            {
                options |= 0x08;
            }

            if (version.SupportsSubscriptionOptions())
            {
                options |= (byte)((byte)subscription.RetainHandling << 4);
            }

            WriteByte(writer, options);
        }
    }

    /// <summary>
    /// 编码 SUBACK 报文。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    private static void EncodeSubAck(
        MqttSubAckPacket packet,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        if (packet.PacketIdentifier == 0 || packet.ReasonCodes.IsEmpty)
        {
            throw new ArgumentException("The MQTT SUBACK packet is invalid.", nameof(packet));
        }

        foreach (byte reasonCode in packet.ReasonCodes.Span)
        {
            if (!MqttZeroProtocolValidator.IsValidSubAckReasonCode(reasonCode))
            {
                throw new ArgumentException(
                    "The MQTT SUBACK reason code is invalid.",
                    nameof(packet));
            }
        }

        if (!version.SupportsProperties())
        {
            int v311BodyLength = 2 + packet.ReasonCodes.Length;
            Span<byte> v311Header = writer.GetSpan(5);
            v311Header[0] =
                MqttPacketHeader.GetFirstByte(MqttPacketType.SubAck);
            int v311LengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(
                v311Header[1..],
                v311BodyLength);
            writer.Advance(1 + v311LengthBytes);
            WriteUInt16(writer, packet.PacketIdentifier);
            Span<byte> v311Codes = writer.GetSpan(packet.ReasonCodes.Length);
            for (int index = 0; index < packet.ReasonCodes.Length; index++)
            {
                byte code = packet.ReasonCodes.Span[index];
                v311Codes[index] = code <= 0x02 ? code : (byte)0x80;
            }

            writer.Advance(packet.ReasonCodes.Length);
            return;
        }

        int propertiesLength = Mqtt5PropertyWriter.GetReasonPropertiesLength(
            packet.ReasonString,
            packet.UserProperties);
        int bodyLength = 2 +
            MqttZeroWireFormat.GetVariableByteIntegerSize(propertiesLength) +
            propertiesLength +
            packet.ReasonCodes.Length;

        Span<byte> fixedHeader = writer.GetSpan(1 + 4);
        fixedHeader[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.SubAck);
        int lengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(fixedHeader[1..], bodyLength);
        writer.Advance(1 + lengthBytes);
        WriteUInt16(writer, packet.PacketIdentifier);
        Mqtt5PropertyWriter.WriteReasonProperties(
            writer,
            packet.ReasonString,
            packet.UserProperties);

        Span<byte> reasonCodes = writer.GetSpan(packet.ReasonCodes.Length);
        packet.ReasonCodes.Span.CopyTo(reasonCodes);
        writer.Advance(packet.ReasonCodes.Length);
    }

    /// <summary>
    /// 编码退订。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    private static void EncodeUnsubscribe(
        MqttUnsubscribePacket packet,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        if (packet.PacketIdentifier == 0 || packet.TopicFilters.Count == 0)
        {
            throw new ArgumentException(
                "The MQTT UNSUBSCRIBE packet is invalid.",
                nameof(packet));
        }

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
            if (!MqttZeroProtocolValidator.IsValidTopicFilter(topicFilter))
            {
                throw new ArgumentException(
                    "The MQTT unsubscribe topic filter is invalid.",
                    nameof(packet));
            }

            bodyLength += 2 + (int)topicFilter.Length;
        }

        Span<byte> fixedHeader = writer.GetSpan(1 + 4);
        fixedHeader[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.Unsubscribe);
        int lengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(fixedHeader[1..], bodyLength);
        writer.Advance(1 + lengthBytes);
        WriteUInt16(writer, packet.PacketIdentifier);
        if (version.SupportsProperties())
        {
            Mqtt5PropertyWriter.WriteUnsubscribeProperties(packet, writer);
        }

        foreach (ReadOnlySequence<byte> topicFilter in packet.TopicFilters)
        {
            WriteUtf8(writer, topicFilter);
        }
    }

    /// <summary>
    /// 编码 UNSUBACK 报文。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    private static void EncodeUnsubAck(
        MqttUnsubAckPacket packet,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        if (packet.PacketIdentifier == 0 || packet.ReasonCodes.IsEmpty)
        {
            throw new ArgumentException("The MQTT UNSUBACK packet is invalid.", nameof(packet));
        }

        foreach (byte reasonCode in packet.ReasonCodes.Span)
        {
            if (!MqttZeroProtocolValidator.IsValidUnsubAckReasonCode(reasonCode))
            {
                throw new ArgumentException(
                    "The MQTT UNSUBACK reason code is invalid.",
                    nameof(packet));
            }
        }

        if (!version.SupportsProperties())
        {
            Span<byte> v311Header = writer.GetSpan(4);
            v311Header[0] =
                MqttPacketHeader.GetFirstByte(MqttPacketType.UnsubAck);
            v311Header[1] = 2;
            BinaryPrimitives.WriteUInt16BigEndian(
                v311Header[2..],
                packet.PacketIdentifier);
            writer.Advance(4);
            return;
        }

        int propertiesLength = Mqtt5PropertyWriter.GetReasonPropertiesLength(
            packet.ReasonString,
            packet.UserProperties);
        int bodyLength = 2 +
            MqttZeroWireFormat.GetVariableByteIntegerSize(propertiesLength) +
            propertiesLength +
            packet.ReasonCodes.Length;

        Span<byte> fixedHeader = writer.GetSpan(1 + 4);
        fixedHeader[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.UnsubAck);
        int lengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(fixedHeader[1..], bodyLength);
        writer.Advance(1 + lengthBytes);
        WriteUInt16(writer, packet.PacketIdentifier);
        Mqtt5PropertyWriter.WriteReasonProperties(
            writer,
            packet.ReasonString,
            packet.UserProperties);
        Span<byte> reasonCodes = writer.GetSpan(packet.ReasonCodes.Length);
        packet.ReasonCodes.Span.CopyTo(reasonCodes);
        writer.Advance(packet.ReasonCodes.Length);
    }

    /// <summary>
    /// 为 SUBACK 分配属性。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="reasonString">原因字符串。</param>
    /// <param name="userProperties">用户属性。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool AssignSubAckProperties(
        MqttSubAckPacket packet,
        string? reasonString,
        IReadOnlyList<MqttUserProperty> userProperties)
    {
        packet.ReasonString = reasonString;
        packet.UserProperties = userProperties;
        return true;
    }

    /// <summary>
    /// 为 UNSUBACK 分配属性。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="reasonString">原因字符串。</param>
    /// <param name="userProperties">用户属性。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool AssignUnsubAckProperties(
        MqttUnsubAckPacket packet,
        string? reasonString,
        IReadOnlyList<MqttUserProperty> userProperties)
    {
        packet.ReasonString = reasonString;
        packet.UserProperties = userProperties;
        return true;
    }

}
