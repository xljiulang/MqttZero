using System.Buffers;
using System.Buffers.Binary;

namespace MqttZero.Protocol;

/// <summary>
/// MQTT 报文的统一解码与编码入口，按报文族拆成多个分部文件。
/// </summary>
internal static partial class MqttPacketCodec
{
    /// <summary>
    /// 尝试解码 CONNECT 报文。
    /// </summary>
    /// <param name="firstByte">第一个字节。</param>
    /// <param name="reader">读取器。</param>
    /// <param name="packet">报文。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryDecodeConnect(
        byte firstByte,
        ref SequenceReader<byte> reader,
        out MqttPacket? packet)
    {
        packet = null;
        if ((firstByte & 0x0F) != 0 ||
            !TryReadUtf8(ref reader, out ReadOnlySequence<byte> protocolName) ||
            protocolName.Length != 4 ||
            !protocolName.FirstSpan.SequenceEqual("MQTT"u8) ||
            !reader.TryRead(out byte protocolVersion) ||
            !reader.TryRead(out byte connectFlags) ||
            (connectFlags & 0x01) != 0 ||
            !MqttZeroWireFormat.TryReadUInt16(
                ref reader,
                out ushort keepAliveSeconds))
        {
            return false;
        }

        MqttProtocolVersion version = (MqttProtocolVersion)protocolVersion;
        if (version is not MqttProtocolVersion.V311 and not MqttProtocolVersion.V500)
        {
            return false;
        }

        ReadOnlySequence<byte> properties = ReadOnlySequence<byte>.Empty;
        if (version.SupportsProperties() &&
            !TryReadProperties(ref reader, out properties))
        {
            return false;
        }

        if (!TryReadUtf8(ref reader, out ReadOnlySequence<byte> clientId))
        {
            return false;
        }

        bool hasUserName = (connectFlags & 0x80) != 0;
        bool hasPassword = (connectFlags & 0x40) != 0;
        bool willRetain = (connectFlags & 0x20) != 0;
        MqttQualityOfServiceLevel willQos = (MqttQualityOfServiceLevel)((connectFlags >> 3) & 0x03);
        bool hasWill = (connectFlags & 0x04) != 0;

        if ((!hasWill && (willRetain || willQos != MqttQualityOfServiceLevel.AtMostOnce)) ||
            (byte)willQos > (byte)MqttQualityOfServiceLevel.ExactlyOnce)
        {
            return false;
        }

        ReadOnlySequence<byte> willProperties = ReadOnlySequence<byte>.Empty;
        ReadOnlySequence<byte> willTopic = ReadOnlySequence<byte>.Empty;
        ReadOnlySequence<byte> willPayload = ReadOnlySequence<byte>.Empty;
        if (hasWill)
        {
            if ((version.SupportsProperties() &&
                    !TryReadProperties(ref reader, out willProperties)) ||
                !TryReadBinary(ref reader, out willTopic) ||
                !TryReadBinary(ref reader, out willPayload))
            {
                return false;
            }
        }

        ReadOnlySequence<byte> userName = ReadOnlySequence<byte>.Empty;
        if (hasUserName && !TryReadUtf8(ref reader, out userName))
        {
            return false;
        }

        ReadOnlySequence<byte> password = ReadOnlySequence<byte>.Empty;
        if (hasPassword && !TryReadBinary(ref reader, out password))
        {
            return false;
        }

        packet = new MqttConnectPacket
        {
            ProtocolVersion = (MqttProtocolVersion)protocolVersion,
            CleanStart = (connectFlags & 0x02) != 0,
            KeepAliveSeconds = keepAliveSeconds,
            ClientId = clientId,
            HasUserName = hasUserName,
            UserName = userName,
            HasPassword = hasPassword,
            Password = password,
            HasWill = hasWill,
            WillQualityOfServiceLevel = willQos,
            WillRetain = willRetain,
            WillTopic = willTopic,
            WillPayload = willPayload
        };

        if (version.SupportsProperties() &&
            (!Mqtt5PropertyReader.TryReadConnect(
                properties,
                (MqttConnectPacket)packet) ||
                !Mqtt5PropertyReader.TryReadWill(
                    willProperties,
                    (MqttConnectPacket)packet)))
        {
            packet = null;
            return false;
        }

        if (hasWill && !MqttZeroProtocolValidator.IsValidTopicName(willTopic))
        {
            packet = null;
            return false;
        }

        return reader.Remaining == 0;
    }

    /// <summary>
    /// 编码连接。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    private static void EncodeConnect(
        MqttConnectPacket packet,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        if (packet.HasWill &&
            !MqttZeroProtocolValidator.IsValidTopicName(packet.WillTopic))
        {
            throw new ArgumentException("The MQTT Will topic is invalid.", nameof(packet));
        }

        int connectPropertiesLength = version.SupportsProperties()
            ? Mqtt5PropertyWriter.GetConnectPropertiesLength(packet)
            : 0;
        int willPropertiesLength = packet.HasWill
            ? version.SupportsProperties()
                ? Mqtt5PropertyWriter.GetWillPropertiesLength(packet)
                : 0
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

        Span<byte> fixedHeader = writer.GetSpan(1 + 4);
        fixedHeader[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.Connect);
        int lengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(fixedHeader[1..], bodyLength);
        writer.Advance(1 + lengthBytes);

        WriteUtf8(writer, "MQTT"u8);
        WriteByte(writer, (byte)version);
        WriteByte(writer, BuildConnectFlags(packet));
        WriteUInt16(writer, packet.KeepAliveSeconds);
        if (version.SupportsProperties())
        {
            Mqtt5PropertyWriter.WriteConnectProperties(packet, writer);
        }

        WriteUtf8(writer, packet.ClientId);

        if (packet.HasWill)
        {
            if (version.SupportsProperties())
            {
                Mqtt5PropertyWriter.WriteWillProperties(packet, writer);
            }

            WriteUtf8(writer, packet.WillTopic);
            WriteBinary(writer, packet.WillPayload);
        }

        if (packet.HasUserName)
        {
            WriteUtf8(writer, packet.UserName);
        }

        if (packet.HasPassword)
        {
            WriteBinary(writer, packet.Password);
        }
    }

    /// <summary>
    /// 编码 CONNACK 报文。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    private static void EncodeConnAck(
        MqttConnAckPacket packet,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        if (!MqttZeroProtocolValidator.IsValidConnAckReasonCode(packet.ReasonCode) ||
            (packet.SessionPresent && packet.ReasonCode != MqttReasonCode.Success))
        {
            throw new ArgumentException("The MQTT CONNACK packet is invalid.", nameof(packet));
        }

        if (!version.SupportsProperties())
        {
            byte returnCode = GetV311ConnAckReturnCode(packet.ReasonCode);
            Span<byte> v311Header = writer.GetSpan(4);
            v311Header[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.ConnAck);
            v311Header[1] = 2;
            v311Header[2] = packet.SessionPresent ? (byte)1 : (byte)0;
            v311Header[3] = returnCode;
            writer.Advance(4);
            return;
        }

        int propertiesLength = Mqtt5PropertyWriter.GetConnAckPropertiesLength(packet);
        int bodyLength =
            2 +
            MqttZeroWireFormat.GetVariableByteIntegerSize(propertiesLength) +
            propertiesLength;

        Span<byte> fixedHeader = writer.GetSpan(1 + 4);
        fixedHeader[0] = MqttPacketHeader.GetFirstByte(MqttPacketType.ConnAck);
        int lengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(fixedHeader[1..], bodyLength);
        writer.Advance(1 + lengthBytes);
        WriteByte(writer, packet.SessionPresent ? (byte)1 : (byte)0);
        WriteByte(writer, (byte)packet.ReasonCode);
        Mqtt5PropertyWriter.WriteConnAckProperties(packet, writer);
    }

    /// <summary>
    /// 把原因码映射为 MQTT 3.1.1 的 CONNACK 返回码。
    /// </summary>
    /// <param name="reasonCode">原因码。</param>
    /// <returns>返回码。</returns>
    private static byte GetV311ConnAckReturnCode(MqttReasonCode reasonCode)
    {
        return reasonCode switch
        {
            MqttReasonCode.Success => 0,
            MqttReasonCode.UnsupportedProtocolVersion => 1,
            MqttReasonCode.ClientIdentifierNotValid => 2,
            MqttReasonCode.ServerUnavailable or
                MqttReasonCode.ServerBusy or
                MqttReasonCode.SessionTakenOver => 3,
            MqttReasonCode.BadUserNameOrPassword or
                MqttReasonCode.BadAuthenticationMethod => 4,
            MqttReasonCode.NotAuthorized or
                MqttReasonCode.QuotaExceeded or
                MqttReasonCode.Banned => 5,
            _ => 3
        };
    }

    /// <summary>
    /// 构建连接标志。
    /// </summary>
    /// <param name="packet">报文。</param>
    /// <returns>CONNECT 标志字节。</returns>
    private static byte BuildConnectFlags(MqttConnectPacket packet)
    {
        byte flags = 0;
        if (packet.HasUserName)
        {
            flags |= 0x80;
        }

        if (packet.HasPassword)
        {
            flags |= 0x40;
        }

        if (packet.HasWill)
        {
            flags |= 0x04;
            flags |= (byte)((byte)packet.WillQualityOfServiceLevel << 3);
            if (packet.WillRetain)
            {
                flags |= 0x20;
            }
        }

        if (packet.CleanStart)
        {
            flags |= 0x02;
        }

        return flags;
    }

}
