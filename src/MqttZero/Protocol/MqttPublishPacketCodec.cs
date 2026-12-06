using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using static MqttZero.Protocol.Mqtt5PropertyId;

namespace MqttZero.Protocol;

/// <summary>
/// PUBLISH 报文的编解码实现。
/// </summary>
internal static class MqttPublishPacketCodec
{
    /// <summary>
    /// 按指定协议版本尝试解码。
    /// </summary>
    /// <param name="sequence">序列。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="consumed">已消费的字节数。</param>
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
        MqttPublishPropertyLayout propertyLayout = new(true, false, false, false, 0, null);
        if (version.SupportsProperties() &&
            !TryReadProperties(
                ref bodyReader,
                out properties,
                out messageExpiryInterval,
                out subscriptionIdentifier,
                out subscriptionIdentifiers,
                out topicAlias,
                out propertyLayout))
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
            topicAlias,
            propertyLayout);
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
    /// 按指定协议版本编码发布。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    public static int Encode(
        in MqttZeroPublishView view,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer)
    {
        ThrowIfUnknown(version);
        bool supportsProperties = version.SupportsProperties();
        return Encode(
            view,
            version,
            writer,
            supportsProperties ? GetPropertyLength(view) : 0);
    }

    /// <summary>
    /// 按已计算好的属性长度编码发布。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="writer">写入器。</param>
    /// <param name="propertyLength">已计算好的属性段编码长度；协议不支持属性时应为 0。</param>
    /// <returns>编码后的总字节数。</returns>
    public static int Encode(
        in MqttZeroPublishView view,
        MqttProtocolVersion version,
        IBufferWriter<byte> writer,
        int propertyLength)
    {
        ThrowIfUnknown(version);
        bool supportsProperties = version.SupportsProperties();
        int bodyLength = GetBodyLength(view, propertyLength, supportsProperties);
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
                    view.PropertyLayout,
                    view.MessageExpiryInterval);
                WriteAdditionalScalarProperties(writer, view);
            }
        }

        WriteSequence(writer, view.Payload);
        return fixedHeaderLength + bodyLength;
    }

    /// <summary>
    /// 创建 PUBLISH 编码计划。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="version">协议版本。</param>
    /// <returns>编码计划。</returns>
    public static MqttZeroPublishWritePlan CreateWritePlan(
        in MqttZeroPublishView view,
        MqttProtocolVersion version)
    {
        ThrowIfUnknown(version);
        bool supportsProperties = version.SupportsProperties();
        int propertyLength = supportsProperties
            ? GetPropertyLength(view)
            : 0;
        int bodyHeaderLength =
            2 +
            (int)view.Topic.Length +
            (view.QualityOfServiceLevel ==
                MqttQualityOfServiceLevel.AtMostOnce
                ? 0
                : 2) +
            (supportsProperties
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      (uint)propertyLength) +
                  propertyLength
                : 0);
        uint remainingLength = (uint)bodyHeaderLength +
            (uint)view.Payload.Length;
        int remainingLengthSize =
            MqttZeroWireFormat.GetVariableByteIntegerSize(
                remainingLength);
        int headerLength = 1 + remainingLengthSize + bodyHeaderLength;
        return new MqttZeroPublishWritePlan(
            headerLength + (int)view.Payload.Length,
            headerLength,
            propertyLength);
    }

    /// <summary>
    /// 编码头部。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="writer">写入器。</param>
    /// <returns>编码后的头部缓冲区。</returns>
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
                view.PropertyLayout,
                view.MessageExpiryInterval);
            WriteAdditionalScalarProperties(destination, view, ref offset);
        }

        writer.Advance(headerLength);
        return new MqttZeroPublishPacketBuffer(
            writer.WrittenMemory,
            view.Payload);
    }

    /// <summary>
    /// 按协议版本和编码计划预编码 PUBLISH 头部。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="plan">编码计划。</param>
    /// <param name="writer">头部写入器。</param>
    /// <returns>编码后的头部缓冲区。</returns>
    public static MqttZeroPublishPacketBuffer EncodeHeader(
        in MqttZeroPublishView view,
        MqttProtocolVersion version,
        in MqttZeroPublishWritePlan plan,
        MqttZeroPacketWriter writer)
    {
        ThrowIfUnknown(version);
        bool supportsProperties = version.SupportsProperties();
        int bodyHeaderLength =
            2 +
            (int)view.Topic.Length +
            (view.QualityOfServiceLevel ==
                MqttQualityOfServiceLevel.AtMostOnce
                ? 0
                : 2) +
            (supportsProperties
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      (uint)plan.PropertyLength) +
                  plan.PropertyLength
                : 0);
        uint remainingLength = (uint)bodyHeaderLength +
            (uint)view.Payload.Length;
        writer.Reset();
        Span<byte> destination = writer.GetSpan(plan.HeaderLength);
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
        if (view.QualityOfServiceLevel !=
            MqttQualityOfServiceLevel.AtMostOnce)
        {
            BinaryPrimitives.WriteUInt16BigEndian(
                destination[offset..],
                view.PacketIdentifier);
            offset += 2;
        }

        if (supportsProperties)
        {
            offset += MqttZeroWireFormat.WriteVariableByteInteger(
                destination[offset..],
                plan.PropertyLength);
            if (view.Properties.IsEmpty)
            {
                WriteScalarProperties(destination, view, ref offset);
            }
            else
            {
                offset += MqttZeroPublishPropertyTransformer.WriteWithoutMessageExpiry(
                    destination[offset..],
                    view.Properties,
                    view.PropertyLayout,
                    view.MessageExpiryInterval);
                WriteAdditionalScalarProperties(
                    destination,
                    view,
                    ref offset);
            }
        }

        writer.Advance(plan.HeaderLength);
        return new MqttZeroPublishPacketBuffer(
            writer.WrittenMemory,
            view.Payload);
    }

    /// <summary>
    /// 将 Header 和 Payload 复制到一次连续的整包 Span。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="plan">编码计划。</param>
    /// <param name="headerWriter">头部写入器。</param>
    /// <param name="writer">目标写入器。</param>
    /// <returns>编码后的总字节数。</returns>
    public static int EncodeContiguousToWriter(
        in MqttZeroPublishView view,
        MqttProtocolVersion version,
        in MqttZeroPublishWritePlan plan,
        MqttZeroPacketWriter headerWriter,
        IBufferWriter<byte> writer)
    {
        MqttZeroPublishPacketBuffer buffer = EncodeHeader(
            view,
            version,
            plan,
            headerWriter);
        Span<byte> destination = writer.GetSpan(plan.EncodedLength);
        if (destination.Length < plan.EncodedLength)
        {
            throw new InvalidOperationException(
                "The buffer writer did not provide the planned contiguous span.");
        }

        buffer.Header.Span.CopyTo(destination);
        buffer.Payload.CopyTo(
            destination[plan.HeaderLength..]);
        writer.Advance(plan.EncodedLength);
        return plan.EncodedLength;
    }

    /// <summary>
    /// 按指定协议版本编码发布到写入器。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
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
        ThrowIfUnknown(version);
        if (!version.SupportsProperties() ||
            view.Payload.Length >= 64 * 1024 ||
            !view.Properties.IsEmpty)
        {
            return Encode(view, version, writer);
        }

        MqttZeroPublishPacketBuffer buffer = EncodeHeader(view, headerWriter);
        WriteMemory(writer, buffer.Header);
        WriteSequence(writer, view.Payload);
        return buffer.Length;
    }

    /// <summary>
    /// 按指定协议版本获取编码长度。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="version">协议版本。</param>
    /// <returns>计算得到的数值。</returns>
    public static int GetEncodedLength(
        in MqttZeroPublishView view,
        MqttProtocolVersion version)
    {
        ThrowIfUnknown(version);
        bool supportsProperties = version.SupportsProperties();
        return GetEncodedLength(
            view,
            version,
            supportsProperties ? GetPropertyLength(view) : 0);
    }

    /// <summary>
    /// 按已计算好的属性长度获取编码长度。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="version">协议版本。</param>
    /// <param name="propertyLength">已计算好的属性段编码长度；协议不支持属性时应为 0。</param>
    /// <returns>编码后的总字节数。</returns>
    public static int GetEncodedLength(
        in MqttZeroPublishView view,
        MqttProtocolVersion version,
        int propertyLength)
    {
        ThrowIfUnknown(version);
        bool supportsProperties = version.SupportsProperties();
        int bodyLength = GetBodyLength(view, propertyLength, supportsProperties);
        return 1 + MqttZeroWireFormat.GetVariableByteIntegerSize((uint)bodyLength) + bodyLength;
    }

    /// <summary>
    /// 按各段长度获取编码长度。
    /// </summary>
    /// <param name="topicLength">主题编码长度。</param>
    /// <param name="propertyLength">属性段编码长度。</param>
    /// <param name="payloadLength">负载长度。</param>
    /// <param name="qualityOfServiceLevel">服务质量等级。</param>
    /// <param name="version">协议版本。</param>
    /// <returns>编码后的总字节数。</returns>
    internal static int GetEncodedLength(
        int topicLength,
        int propertyLength,
        int payloadLength,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        MqttProtocolVersion version)
    {
        ThrowIfUnknown(version);
        bool supportsProperties = version.SupportsProperties();
        int bodyLength =
            2 +
            topicLength +
            (qualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce ? 0 : 2) +
            (supportsProperties
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      (uint)propertyLength) +
                  propertyLength
                : 0) +
            payloadLength;
        return 1 +
            MqttZeroWireFormat.GetVariableByteIntegerSize((uint)bodyLength) +
            bodyLength;
    }

    /// <summary>
    /// 尝试读取属性。
    /// </summary>
    /// <param name="reader">读取器。</param>
    /// <param name="properties">属性。</param>
    /// <param name="messageExpiryInterval">消息过期间隔。</param>
    /// <param name="subscriptionIdentifier">订阅标识符。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="topicAlias">主题别名。</param>
    /// <param name="propertyLayout">属性布局。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool TryReadProperties(
        ref SequenceReader<byte> reader,
        out ReadOnlySequence<byte> properties,
        out uint? messageExpiryInterval,
        out uint? subscriptionIdentifier,
        out ReadOnlyMemory<uint> subscriptionIdentifiers,
        out ushort? topicAlias,
        out MqttPublishPropertyLayout propertyLayout)
    {
        properties = ReadOnlySequence<byte>.Empty;
        messageExpiryInterval = null;
        subscriptionIdentifier = null;
        subscriptionIdentifiers = ReadOnlyMemory<uint>.Empty;
        topicAlias = null;
        propertyLayout = new MqttPublishPropertyLayout(true, false, false, false, 0, null);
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
        bool hasMessageExpiry = false;
        bool hasSubscriptionIdentifier = false;
        bool hasTopicAlias = false;
        MqttPayloadFormatIndicator? payloadFormatIndicator = null;
        while (propertyReader.Remaining > 0)
        {
            if (!propertyReader.TryRead(out byte identifier))
            {
                return false;
            }

            switch (identifier)
            {
                case PayloadFormatIndicator:
                    if (payloadFormatIndicator.HasValue ||
                        !propertyReader.TryRead(out byte formatIndicator) ||
                        formatIndicator > 1)
                    {
                        return false;
                    }

                    payloadFormatIndicator =
                        (MqttPayloadFormatIndicator)formatIndicator;
                    break;
                case MessageExpiryInterval:
                    if (messageExpiryInterval.HasValue ||
                        !TryReadUInt32(ref propertyReader, out uint expiry))
                    {
                        return false;
                    }

                    messageExpiryInterval = expiry;
                    hasMessageExpiry = true;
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

                    hasSubscriptionIdentifier = true;
                    break;
                case TopicAlias:
                    if (topicAlias.HasValue ||
                        !MqttZeroWireFormat.TryReadUInt16(ref propertyReader, out ushort alias) ||
                        alias == 0)
                    {
                        return false;
                    }

                    topicAlias = alias;
                    hasTopicAlias = true;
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

        propertyLayout = new MqttPublishPropertyLayout(
            true,
            hasMessageExpiry,
            hasSubscriptionIdentifier,
            hasTopicAlias,
            hasMessageExpiry ? length - 5 : length,
            payloadFormatIndicator);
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
    /// 尝试读取 32 位无符号整数。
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
    /// 获取标量属性长度。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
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
    /// 按指定协议版本获取正文长度。
    /// </summary>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="propertyLength">属性段编码长度。</param>
    /// <param name="supportsProperties">协议版本是否支持属性。</param>
    /// <returns>计算得到的数值。</returns>
    private static int GetBodyLength(
        in MqttZeroPublishView view,
        int propertyLength,
        bool supportsProperties)
    {
        return
            2 +
            (int)view.Topic.Length +
            (view.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce ? 0 : 2) +
            (supportsProperties
                ? MqttZeroWireFormat.GetVariableByteIntegerSize(
                      (uint)propertyLength) +
                  propertyLength
                : 0) +
            (int)view.Payload.Length;
    }

    /// <summary>
    /// 拒绝未知协议版本。
    /// </summary>
    /// <param name="version">协议版本。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ThrowIfUnknown(MqttProtocolVersion version)
    {
        if (version == MqttProtocolVersion.Unknown)
        {
            ThrowUnknownVersion(version);
        }
    }

    /// <summary>
    /// 抛出未知协议版本异常。
    /// </summary>
    /// <param name="version">协议版本。</param>
    [DoesNotReturn]
    private static void ThrowUnknownVersion(MqttProtocolVersion version)
    {
        throw new ArgumentException(
            "The MQTT protocol version must be known when encoding.",
            nameof(version));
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
    /// 写入标量属性。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="view">PUBLISH 视图。</param>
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
    /// 写入标量属性。
    /// </summary>
    /// <param name="destination">目标缓冲区。</param>
    /// <param name="view">PUBLISH 视图。</param>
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
    /// <param name="destination">目标缓冲区。</param>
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
    /// <param name="view">PUBLISH 视图。</param>
    /// <returns>计算得到的数值。</returns>
    internal static int GetPropertyLength(in MqttZeroPublishView view)
    {
        if (view.Properties.IsEmpty)
        {
            return GetScalarPropertyLength(view);
        }

        bool hasSubscriptionIdentifier =
            view.PropertyLayout.IsValid && view.PropertyLayout.HasSubscriptionIdentifier;
        bool hasTopicAlias =
            view.PropertyLayout.IsValid && view.PropertyLayout.HasTopicAlias;
        int length = view.PropertyLayout.IsValid
            ? view.PropertyLayout.LengthWithoutMessageExpiry
            : (int)view.Properties.Length;
        if (view.MessageExpiryInterval.HasValue)
        {
            length += 5;
        }

        if (view.SubscriptionIdentifier.HasValue &&
            !hasSubscriptionIdentifier)
        {
            length += 1 + MqttZeroWireFormat.GetVariableByteIntegerSize(view.SubscriptionIdentifier.Value);
        }

        if (!hasSubscriptionIdentifier)
        {
            foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
            {
                length += 1 + MqttZeroWireFormat.GetVariableByteIntegerSize(subscriptionIdentifier);
            }
        }

        if (view.TopicAlias.HasValue &&
            !hasTopicAlias)
        {
            length += 3;
        }

        return length;
    }

    /// <summary>
    /// 写入补充的标量属性。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="view">PUBLISH 视图。</param>
    private static void WriteAdditionalScalarProperties(
        IBufferWriter<byte> writer,
        in MqttZeroPublishView view)
    {
        if (view.SubscriptionIdentifier.HasValue &&
            !view.PropertyLayout.HasSubscriptionIdentifier)
        {
            WriteByte(writer, SubscriptionIdentifier);
            WriteVariableByteInteger(writer, view.SubscriptionIdentifier.Value);
        }

        if (!view.PropertyLayout.HasSubscriptionIdentifier)
        {
            foreach (uint subscriptionIdentifier in view.SubscriptionIdentifiers.Span)
            {
                WriteByte(writer, SubscriptionIdentifier);
                WriteVariableByteInteger(writer, subscriptionIdentifier);
            }
        }

        if (view.TopicAlias.HasValue &&
            !view.PropertyLayout.HasTopicAlias)
        {
            WriteByte(writer, TopicAlias);
            WriteUInt16(writer, view.TopicAlias.Value);
        }
    }

    /// <summary>
    /// 写入补充的标量属性。
    /// </summary>
    /// <param name="destination">目标缓冲区。</param>
    /// <param name="view">PUBLISH 视图。</param>
    /// <param name="offset">偏移。</param>
    private static void WriteAdditionalScalarProperties(
        Span<byte> destination,
        in MqttZeroPublishView view,
        ref int offset)
    {
        if (view.SubscriptionIdentifier.HasValue &&
            !view.PropertyLayout.HasSubscriptionIdentifier)
        {
            destination[offset++] = SubscriptionIdentifier;
            offset += MqttZeroWireFormat.WriteVariableByteInteger(
                destination[offset..],
                (int)view.SubscriptionIdentifier.Value);
        }

        if (!view.PropertyLayout.HasSubscriptionIdentifier)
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
            !view.PropertyLayout.HasTopicAlias)
        {
            destination[offset++] = TopicAlias;
            BinaryPrimitives.WriteUInt16BigEndian(
                destination[offset..],
                view.TopicAlias.Value);
            offset += sizeof(ushort);
        }
    }

    /// <summary>
    /// 写入标量属性。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="view">PUBLISH 视图。</param>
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
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteByte(IBufferWriter<byte> writer, byte value)
    {
        Span<byte> destination = writer.GetSpan(1);
        destination[0] = value;
        writer.Advance(1);
    }

    /// <summary>
    /// 写入 16 位无符号整数。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteUInt16(IBufferWriter<byte> writer, ushort value)
    {
        Span<byte> destination = writer.GetSpan(2);
        BinaryPrimitives.WriteUInt16BigEndian(destination, value);
        writer.Advance(2);
    }

    /// <summary>
    /// 写入 32 位无符号整数。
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
