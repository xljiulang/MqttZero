using System.Buffers;
using System.Buffers.Binary;
using static MqttZero.Protocol.Mqtt5PropertyId;

namespace MqttZero.Protocol;

/// <summary>
/// PUBLISH 报文的编解码实现。
/// </summary>
internal static class MqttPublishPacketCodec
{
    /// <summary>
    /// 尝试Decode。
    /// </summary>
    /// <param name="sequence">序列。</param>
    /// <param name="view">对应的 view。</param>
    /// <param name="consumed">对应的 consumed。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool TryDecode(
        in ReadOnlySequence<byte> sequence,
        out MqttZeroPublishView view,
        out long consumed)
    {
        return TryDecode(
            sequence,
            MqttProtocolVersion.V500,
            out view,
            out consumed);
    }

    /// <summary>
    /// 按指定协议版本尝试解码。
    /// </summary>
    /// <param name="sequence">序列。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="view">对应的 view。</param>
    /// <param name="consumed">对应的 consumed。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool TryDecode(
        in ReadOnlySequence<byte> sequence,
        MqttProtocolVersion version,
        out MqttZeroPublishView view,
        out long consumed)
    {
        view = default;
        consumed = 0;
        if (sequence.IsEmpty)
        {
            return false;
        }

        SequenceReader<byte> reader = new(sequence);
        if (!reader.TryRead(out byte firstByte) || (firstByte >> 4) != (byte)MqttPacketType.Publish)
        {
            return false;
        }

        if (!MqttZeroWireFormat.TryReadVariableByteInteger(ref reader, out int remainingLength) ||
            reader.Remaining < remainingLength)
        {
            return false;
        }

        ReadOnlySequence<byte> body = sequence.Slice(reader.Position, remainingLength);
        SequenceReader<byte> bodyReader = new(body);
        if (!TryReadTopic(ref bodyReader, out ReadOnlySequence<byte> topic))
        {
            return false;
        }

        MqttQualityOfServiceLevel qos = (MqttQualityOfServiceLevel)((firstByte >> 1) & 0x03);
        if ((byte)qos > (byte)MqttQualityOfServiceLevel.ExactlyOnce)
        {
            return false;
        }

        ushort packetIdentifier = 0;
        if (qos > MqttQualityOfServiceLevel.AtMostOnce &&
            (!MqttZeroWireFormat.TryReadUInt16(ref bodyReader, out packetIdentifier) ||
                packetIdentifier == 0))
        {
            return false;
        }

        ReadOnlySequence<byte> properties = ReadOnlySequence<byte>.Empty;
        uint? messageExpiryInterval = null;
        uint? subscriptionIdentifier = null;
        ReadOnlyMemory<uint> subscriptionIdentifiers = ReadOnlyMemory<uint>.Empty;
        ushort? topicAlias = null;
        if (version.SupportsProperties() &&
            !TryReadProperties(
                ref bodyReader,
                out properties,
                out messageExpiryInterval,
                out subscriptionIdentifier,
                out subscriptionIdentifiers,
                out topicAlias))
        {
            return false;
        }

        ReadOnlySequence<byte> payload = bodyReader.Sequence.Slice(bodyReader.Position);
        view = new MqttZeroPublishView(
            topic,
            properties,
            payload,
            qos,
            packetIdentifier,
            (firstByte & 0x08) != 0,
            (firstByte & 0x01) != 0,
            messageExpiryInterval,
            subscriptionIdentifier,
            subscriptionIdentifiers,
            topicAlias);
        if ((!topic.IsEmpty && !MqttZeroProtocolValidator.IsValidTopicName(topic)) ||
            (topic.IsEmpty && !topicAlias.HasValue))
        {
            view = default;
            return false;
        }

        consumed = reader.Consumed + remainingLength;
        return true;
    }

    /// <summary>
    /// 编码。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <param name="writer">写入器。</param>
    public static void Encode(in MqttZeroPublishView view, IBufferWriter<byte> writer)
    {
        Encode(view, MqttProtocolVersion.V500, writer);
    }

    /// <summary>
    /// 按指定协议版本编码发布。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    public static void Encode(
        in MqttZeroPublishView view,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        int bodyLength = GetBodyLength(view, version);
        bool supportsProperties = version.SupportsProperties();
        int propertyLength = supportsProperties ? GetPropertyLength(view) : 0;
        Span<byte> fixedHeader = writer.GetSpan(5);
        fixedHeader[0] = MqttPacketHeader.GetPublishFirstByte(
            view.Duplicate,
            view.QualityOfServiceLevel,
            view.Retain);
        int fixedHeaderLength = 1 + MqttZeroWireFormat.WriteVariableByteInteger(fixedHeader[1..], bodyLength);
        writer.Advance(fixedHeaderLength);
        WriteUInt16(writer, (ushort)view.Topic.Length);
        WriteSequence(writer, view.Topic);
        if (view.QualityOfServiceLevel != MqttQualityOfServiceLevel.AtMostOnce)
        {
            WriteUInt16(writer, view.PacketIdentifier);
        }

        if (supportsProperties)
        {
            Span<byte> propertyLengthSpan = writer.GetSpan(4);
            int propertyLengthBytes = MqttZeroWireFormat.WriteVariableByteInteger(
                propertyLengthSpan,
                propertyLength);
            writer.Advance(propertyLengthBytes);
            if (view.Properties.IsEmpty)
            {
                WriteScalarProperties(writer, view);
            }
            else
            {
                MqttZeroPublishPropertyTransformer.WriteWithoutMessageExpiry(
                    writer,
                    view.Properties,
                    view.MessageExpiryInterval);
                WriteAdditionalScalarProperties(writer, view);
            }
        }

        WriteSequence(writer, view.Payload);
    }

    /// <summary>
    /// 编码头部。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <param name="writer">写入器。</param>
    /// <returns>对应的结果。</returns>
    public static MqttZeroPublishPacketBuffer EncodeHeader(
        in MqttZeroPublishView view,
        MqttZeroPacketWriter writer)
    {
        int propertyLength = GetPropertyLength(view);
        int bodyHeaderLength =
            2 +
            (int)view.Topic.Length +
            (view.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce ? 0 : 2) +
            MqttZeroWireFormat.GetVariableByteIntegerSize((uint)propertyLength) +
            propertyLength;
        uint remainingLength = (uint)bodyHeaderLength +
            (uint)view.Payload.Length;
        int remainingLengthSize = MqttZeroWireFormat.GetVariableByteIntegerSize(remainingLength);
        int headerLength = 1 + remainingLengthSize + bodyHeaderLength;
        writer.Reset();
        Span<byte> destination = writer.GetSpan(headerLength);
        int offset = 0;
        destination[offset++] = MqttPacketHeader.GetPublishFirstByte(
            view.Duplicate,
            view.QualityOfServiceLevel,
            view.Retain);
        offset += MqttZeroWireFormat.WriteVariableByteInteger(
            destination[offset..],
            (int)remainingLength);
        BinaryPrimitives.WriteUInt16BigEndian(
            destination[offset..],
            (ushort)view.Topic.Length);
        offset += 2;
        WriteSequence(destination, view.Topic, ref offset);
        if (view.QualityOfServiceLevel != MqttQualityOfServiceLevel.AtMostOnce)
        {
            BinaryPrimitives.WriteUInt16BigEndian(
                destination[offset..],
                view.PacketIdentifier);
            offset += 2;
        }

        offset += MqttZeroWireFormat.WriteVariableByteInteger(
            destination[offset..],
            propertyLength);
        if (view.Properties.IsEmpty)
        {
            WriteScalarProperties(destination, view, ref offset);
        }
        else
        {
            offset += MqttZeroPublishPropertyTransformer.WriteWithoutMessageExpiry(
                destination[offset..],
                view.Properties,
                view.MessageExpiryInterval);
            WriteAdditionalScalarProperties(destination, view, ref offset);
        }

        writer.Advance(headerLength);
        return new MqttZeroPublishPacketBuffer(
            writer.WrittenMemory,
            view.Payload);
    }

    /// <summary>
    /// 编码To写入器。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <param name="headerWriter">头部写入器。</param>
    /// <param name="writer">写入器。</param>
    /// <returns>计算得到的数值。</returns>
    public static int EncodeToWriter(
        in MqttZeroPublishView view,
        MqttZeroPacketWriter headerWriter,
        IBufferWriter<byte> writer)
    {
        return EncodeToWriter(
            view,
            MqttProtocolVersion.V500,
            headerWriter,
            writer);
    }

    /// <summary>
    /// 按指定协议版本编码发布到写入器。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="headerWriter">头部写入器。</param>
    /// <param name="writer">写入器。</param>
    /// <returns>计算得到的数值。</returns>
    public static int EncodeToWriter(
        in MqttZeroPublishView view,
        MqttProtocolVersion version,
        MqttZeroPacketWriter headerWriter,
        IBufferWriter<byte> writer)
    {
        if (!version.SupportsProperties() ||
            view.Payload.Length >= 64 * 1024 ||
            !view.Properties.IsEmpty)
        {
            int encodedLength = GetEncodedLength(view, version);
            Encode(view, version, writer);
            return encodedLength;
        }

        MqttZeroPublishPacketBuffer buffer = EncodeHeader(view, headerWriter);
        WriteMemory(writer, buffer.Header);
        WriteSequence(writer, view.Payload);
        return buffer.Length;
    }

    /// <summary>
    /// 获取Encoded长度。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <returns>计算得到的数值。</returns>
    public static int GetEncodedLength(in MqttZeroPublishView view)
    {
        return GetEncodedLength(view, MqttProtocolVersion.V500);
    }

    /// <summary>
    /// 按指定协议版本获取编码长度。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <param name="version">协议版本。</param>
    /// <returns>计算得到的数值。</returns>
    public static int GetEncodedLength(
        in MqttZeroPublishView view,
        MqttProtocolVersion version)
    {
        int bodyLength = GetBodyLength(view, version);
        return 1 + MqttZeroWireFormat.GetVariableByteIntegerSize((uint)bodyLength) + bodyLength;
    }

    /// <summary>
    /// 尝试读取属性。
    /// </summary>
    /// <param name="reader">读取器。</param>
    /// <param name="properties">属性。</param>
    /// <param name="messageExpiryInterval">消息Expiry间隔。</param>
    /// <param name="subscriptionIdentifier">订阅标识符。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="topicAlias">主题别名。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryReadProperties(
        ref SequenceReader<byte> reader,
        out ReadOnlySequence<byte> properties,
        out uint? messageExpiryInterval,
        out uint? subscriptionIdentifier,
        out ReadOnlyMemory<uint> subscriptionIdentifiers,
        out ushort? topicAlias)
    {
        properties = ReadOnlySequence<byte>.Empty;
        messageExpiryInterval = null;
        subscriptionIdentifier = null;
        subscriptionIdentifiers = ReadOnlyMemory<uint>.Empty;
        topicAlias = null;
        if (!MqttZeroWireFormat.TryReadVariableByteInteger(ref reader, out int length) ||
            reader.Remaining < length)
        {
            return false;
        }

        if (length == 0)
        {
            return true;
        }

        properties = reader.Sequence.Slice(reader.Position, length);
        SequenceReader<byte> propertyReader = new(properties);
        while (propertyReader.Remaining > 0)
        {
            if (!propertyReader.TryRead(out byte identifier))
            {
                return false;
            }

            switch (identifier)
            {
                case MessageExpiryInterval:
                    if (messageExpiryInterval.HasValue ||
                        !TryReadUInt32(ref propertyReader, out uint expiry))
                    {
                        return false;
                    }

                    messageExpiryInterval = expiry;
                    break;
                case SubscriptionIdentifier:
                    if (!MqttZeroWireFormat.TryReadVariableByteInteger(ref propertyReader, out int subscriptionId) ||
                        subscriptionId == 0)
                    {
                        return false;
                    }

                    if (!subscriptionIdentifier.HasValue &&
                        subscriptionIdentifiers.IsEmpty)
                    {
                        subscriptionIdentifier = (uint)subscriptionId;
                    }
                    else
                    {
                        uint first = subscriptionIdentifier ??
                            subscriptionIdentifiers.Span[0];
                        uint[] identifiers = subscriptionIdentifiers.IsEmpty
                            ? new[] { first, (uint)subscriptionId }
                            : new uint[subscriptionIdentifiers.Length + 1];
                        if (!subscriptionIdentifiers.IsEmpty)
                        {
                            subscriptionIdentifiers.Span.CopyTo(identifiers);
                            identifiers[^1] = (uint)subscriptionId;
                        }

                        subscriptionIdentifier = null;
                        subscriptionIdentifiers = identifiers;
                    }

                    break;
                case TopicAlias:
                    if (topicAlias.HasValue ||
                        !MqttZeroWireFormat.TryReadUInt16(ref propertyReader, out ushort alias) ||
                        alias == 0)
                    {
                        return false;
                    }

                    topicAlias = alias;
                    break;
                default:
                    if (!Mqtt5PropertySchema.IsAllowed(MqttPacketType.Publish, identifier) ||
                        !Mqtt5PropertyLayout.TrySkip(identifier, ref propertyReader))
                    {
                        return false;
                    }

                    break;
            }
        }

        reader.Advance(length);
        return true;
    }

    /// <summary>
    /// 尝试读取主题。
    /// </summary>
    /// <param name="reader">读取器。</param>
    /// <param name="topic">主题。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryReadTopic(ref SequenceReader<byte> reader, out ReadOnlySequence<byte> topic)
    {
        if (!MqttZeroWireFormat.TryReadUInt16(ref reader, out ushort length) || reader.Remaining < length)
        {
            topic = ReadOnlySequence<byte>.Empty;
            return false;
        }

        topic = length == 0
            ? ReadOnlySequence<byte>.Empty
            : reader.Sequence.Slice(reader.Position, length);
        reader.Advance(length);
        return true;
    }

    /// <summary>
    /// 尝试读取UInt32。
    /// </summary>
    /// <param name="reader">读取器。</param>
    /// <param name="value">值。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryReadUInt32(ref SequenceReader<byte> reader, out uint value)
    {
        value = 0;
        Span<byte> bytes = stackalloc byte[4];
        for (int index = 0; index < bytes.Length; index++)
        {
            if (!reader.TryRead(out bytes[index]))
            {
                return false;
            }
        }

        value = BinaryPrimitives.ReadUInt32BigEndian(bytes);
        return true;
    }

    /// <summary>
    /// 获取Scalar属性长度。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <returns>计算得到的数值。</returns>
    private static int GetScalarPropertyLength(in MqttZeroPublishView view)
    {
        int length = 0;
        if (view.MessageExpiryInterval.HasValue)
        {
            length += 5;
        }

        if (view.SubscriptionIdentifier.HasValue)
        {
            length += 1 + MqttZeroWireFormat.GetVariableByteIntegerSize(view.SubscriptionIdentifier.Value);
        }

        foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
        {
            length += 1 + MqttZeroWireFormat.GetVariableByteIntegerSize(subscriptionIdentifier);
        }

        if (view.TopicAlias.HasValue)
        {
            length += 3;
        }

        return length;
    }

    /// <summary>
    /// 获取正文长度。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <returns>计算得到的数值。</returns>
    private static int GetBodyLength(in MqttZeroPublishView view)
    {
        return GetBodyLength(view, MqttProtocolVersion.V500);
    }

    /// <summary>
    /// 按指定协议版本获取正文长度。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <param name="version">协议版本。</param>
    /// <returns>计算得到的数值。</returns>
    private static int GetBodyLength(
        in MqttZeroPublishView view,
        MqttProtocolVersion version)
    {
        int propertyLength = version.SupportsProperties()
            ? GetPropertyLength(view)
            : 0;
        return
            2 +
            (int)view.Topic.Length +
            (view.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce ? 0 : 2) +
            (version.SupportsProperties()
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      (uint)propertyLength) +
                  propertyLength
                : 0) +
            (int)view.Payload.Length;
    }

    /// <summary>
    /// 写入序列。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteSequence(
        MqttZeroPacketWriter writer,
        ReadOnlySequence<byte> value)
    {
        if (value.IsSingleSegment)
        {
            writer.WriteBytes(value.FirstSpan);
            return;
        }

        foreach (ReadOnlyMemory<byte> segment in value)
        {
            writer.WriteBytes(segment.Span);
        }
    }

    /// <summary>
    /// 写入Scalar属性。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="view">对应的 view。</param>
    private static void WriteScalarProperties(
        MqttZeroPacketWriter writer,
        in MqttZeroPublishView view)
    {
        if (view.MessageExpiryInterval.HasValue)
        {
            writer.WriteByte(MessageExpiryInterval);
            writer.WriteUInt32(view.MessageExpiryInterval.Value);
        }

        if (view.SubscriptionIdentifier.HasValue)
        {
            writer.WriteByte(SubscriptionIdentifier);
            writer.WriteVariableByteInteger(view.SubscriptionIdentifier.Value);
        }

        foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
        {
            writer.WriteByte(SubscriptionIdentifier);
            writer.WriteVariableByteInteger(subscriptionIdentifier);
        }

        if (view.TopicAlias.HasValue)
        {
            writer.WriteByte(TopicAlias);
            writer.WriteUInt16(view.TopicAlias.Value);
        }
    }

    /// <summary>
    /// 写入Scalar属性。
    /// </summary>
    /// <param name="destination">对应的 destination。</param>
    /// <param name="view">对应的 view。</param>
    /// <param name="offset">偏移。</param>
    private static void WriteScalarProperties(
        Span<byte> destination,
        in MqttZeroPublishView view,
        ref int offset)
    {
        if (view.MessageExpiryInterval.HasValue)
        {
            destination[offset++] = MessageExpiryInterval;
            BinaryPrimitives.WriteUInt32BigEndian(
                destination[offset..],
                view.MessageExpiryInterval.Value);
            offset += sizeof(uint);
        }

        if (view.SubscriptionIdentifier.HasValue)
        {
            destination[offset++] = SubscriptionIdentifier;
            offset += MqttZeroWireFormat.WriteVariableByteInteger(
                destination[offset..],
                (int)view.SubscriptionIdentifier.Value);
        }

        foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
        {
            destination[offset++] = SubscriptionIdentifier;
            offset += MqttZeroWireFormat.WriteVariableByteInteger(
                destination[offset..],
                (int)subscriptionIdentifier);
        }

        if (view.TopicAlias.HasValue)
        {
            destination[offset++] = TopicAlias;
            BinaryPrimitives.WriteUInt16BigEndian(
                destination[offset..],
                view.TopicAlias.Value);
            offset += sizeof(ushort);
        }
    }

    /// <summary>
    /// 写入序列。
    /// </summary>
    /// <param name="destination">对应的 destination。</param>
    /// <param name="value">值。</param>
    /// <param name="offset">偏移。</param>
    private static void WriteSequence(
        Span<byte> destination,
        ReadOnlySequence<byte> value,
        ref int offset)
    {
        value.CopyTo(destination[offset..]);
        offset += (int)value.Length;
    }

    /// <summary>
    /// 获取属性长度。
    /// </summary>
    /// <param name="view">对应的 view。</param>
    /// <returns>计算得到的数值。</returns>
    private static int GetPropertyLength(in MqttZeroPublishView view)
    {
        if (view.Properties.IsEmpty)
        {
            return GetScalarPropertyLength(view);
        }

        int length = MqttZeroPublishPropertyTransformer.GetLengthWithoutMessageExpiry(
            view.Properties);
        if (view.MessageExpiryInterval.HasValue)
        {
            length += 5;
        }

        bool hasEncodedSubscriptionIdentifiers =
            MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                SubscriptionIdentifier);
        if (view.SubscriptionIdentifier.HasValue &&
            !hasEncodedSubscriptionIdentifiers)
        {
            length += 1 + MqttZeroWireFormat.GetVariableByteIntegerSize(view.SubscriptionIdentifier.Value);
        }

        if (!hasEncodedSubscriptionIdentifiers)
        {
            foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
            {
                length += 1 + MqttZeroWireFormat.GetVariableByteIntegerSize(subscriptionIdentifier);
            }
        }

        if (view.TopicAlias.HasValue &&
            !MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                TopicAlias))
        {
            length += 3;
        }

        return length;
    }

    /// <summary>
    /// 写入AdditionalScalar属性。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="view">对应的 view。</param>
    private static void WriteAdditionalScalarProperties(
        IBufferWriter<byte> writer,
        in MqttZeroPublishView view)
    {
        if (view.SubscriptionIdentifier.HasValue &&
            !MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                SubscriptionIdentifier))
        {
            WriteByte(writer, SubscriptionIdentifier);
            WriteVariableByteInteger(writer, view.SubscriptionIdentifier.Value);
        }

        bool hasEncodedSubscriptionIdentifiers =
            MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                SubscriptionIdentifier);
        if (!hasEncodedSubscriptionIdentifiers)
        {
            foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
            {
                WriteByte(writer, SubscriptionIdentifier);
                WriteVariableByteInteger(writer, subscriptionIdentifier);
            }
        }

        if (view.TopicAlias.HasValue &&
            !MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                TopicAlias))
        {
            WriteByte(writer, TopicAlias);
            WriteUInt16(writer, view.TopicAlias.Value);
        }
    }

    /// <summary>
    /// 写入AdditionalScalar属性。
    /// </summary>
    /// <param name="destination">对应的 destination。</param>
    /// <param name="view">对应的 view。</param>
    /// <param name="offset">偏移。</param>
    private static void WriteAdditionalScalarProperties(
        Span<byte> destination,
        in MqttZeroPublishView view,
        ref int offset)
    {
        if (view.SubscriptionIdentifier.HasValue &&
            !MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                SubscriptionIdentifier))
        {
            destination[offset++] = SubscriptionIdentifier;
            offset += MqttZeroWireFormat.WriteVariableByteInteger(
                destination[offset..],
                (int)view.SubscriptionIdentifier.Value);
        }

        bool hasEncodedSubscriptionIdentifiers =
            MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                SubscriptionIdentifier);
        if (!hasEncodedSubscriptionIdentifiers)
        {
            foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
            {
                destination[offset++] = SubscriptionIdentifier;
                offset += MqttZeroWireFormat.WriteVariableByteInteger(
                    destination[offset..],
                    (int)subscriptionIdentifier);
            }
        }

        if (view.TopicAlias.HasValue &&
            !MqttZeroPublishPropertyTransformer.ContainsProperty(
                view.Properties,
                TopicAlias))
        {
            destination[offset++] = TopicAlias;
            BinaryPrimitives.WriteUInt16BigEndian(
                destination[offset..],
                view.TopicAlias.Value);
            offset += sizeof(ushort);
        }
    }

    /// <summary>
    /// 写入Scalar属性。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="view">对应的 view。</param>
    private static void WriteScalarProperties(IBufferWriter<byte> writer, in MqttZeroPublishView view)
    {
        if (view.MessageExpiryInterval.HasValue)
        {
            WriteByte(writer, MessageExpiryInterval);
            WriteUInt32(writer, view.MessageExpiryInterval.Value);
        }

        if (view.SubscriptionIdentifier.HasValue)
        {
            WriteByte(writer, SubscriptionIdentifier);
            WriteVariableByteInteger(writer, view.SubscriptionIdentifier.Value);
        }

        foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
        {
            WriteByte(writer, SubscriptionIdentifier);
            WriteVariableByteInteger(writer, subscriptionIdentifier);
        }

        if (view.TopicAlias.HasValue)
        {
            WriteByte(writer, TopicAlias);
            WriteUInt16(writer, view.TopicAlias.Value);
        }
    }

    /// <summary>
    /// 写入序列。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteSequence(IBufferWriter<byte> writer, ReadOnlySequence<byte> value)
    {
        foreach (ReadOnlyMemory<byte> segment in value)
        {
            WriteMemory(writer, segment);
        }
    }

    /// <summary>
    /// 按缓冲区写入器当前选择的 Span 分块写入内存。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteMemory(
        IBufferWriter<byte> writer,
        ReadOnlyMemory<byte> value)
    {
        ReadOnlySpan<byte> remaining = value.Span;
        while (!remaining.IsEmpty)
        {
            Span<byte> destination = writer.GetSpan();
            if (destination.IsEmpty)
            {
                throw new InvalidOperationException(
                    "The buffer writer returned an empty span.");
            }

            int length = Math.Min(remaining.Length, destination.Length);
            remaining[..length].CopyTo(destination);
            writer.Advance(length);
            remaining = remaining[length..];
        }
    }

    /// <summary>
    /// 写入字节。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteByte(IBufferWriter<byte> writer, byte value)
    {
        Span<byte> destination = writer.GetSpan(1);
        destination[0] = value;
        writer.Advance(1);
    }

    /// <summary>
    /// 写入UInt16。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteUInt16(IBufferWriter<byte> writer, ushort value)
    {
        Span<byte> destination = writer.GetSpan(2);
        BinaryPrimitives.WriteUInt16BigEndian(destination, value);
        writer.Advance(2);
    }

    /// <summary>
    /// 写入UInt32。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteUInt32(IBufferWriter<byte> writer, uint value)
    {
        Span<byte> destination = writer.GetSpan(4);
        BinaryPrimitives.WriteUInt32BigEndian(destination, value);
        writer.Advance(4);
    }

    /// <summary>
    /// 写入变长字节整数。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteVariableByteInteger(IBufferWriter<byte> writer, uint value)
    {
        Span<byte> destination = writer.GetSpan(4);
        int length = MqttZeroWireFormat.WriteVariableByteInteger(
            destination,
            (int)value);
        writer.Advance(length);
    }
}
