using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;

namespace MqttZero.Protocol;

/// <summary>
/// 在不整体解码的前提下重写 PUBLISH 属性。
/// </summary>
internal static class MqttZeroPublishPropertyTransformer
{
    /// <summary>
    /// 扫描一次属性段，得到长度与关键属性是否存在。
    /// </summary>
    /// <param name="properties">属性段。</param>
    /// <param name="layout">解析出的布局。</param>
    /// <returns>属性段可解析时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool TryAnalyze(
        ReadOnlySequence<byte> properties,
        out MqttPublishPropertyLayout layout)
    {
        if (properties.IsEmpty)
        {
            layout = new MqttPublishPropertyLayout(true, false, false, false, 0, null);
            return true;
        }

        SequenceReader<byte> reader = new(properties);
        bool hasMessageExpiry = false;
        bool hasSubscriptionIdentifier = false;
        bool hasTopicAlias = false;
        MqttPayloadFormatIndicator? payloadFormatIndicator = null;
        int lengthWithoutMessageExpiry = 0;
        while (reader.Remaining > 0)
        {
            long start = reader.Consumed;
            if (!reader.TryRead(out byte identifier) ||
                !Mqtt5PropertySchema.IsAllowed(MqttPacketType.Publish, identifier))
            {
                layout = MqttPublishPropertyLayout.Invalid;
                return false;
            }

            if (identifier == Mqtt5PropertyId.PayloadFormatIndicator)
            {
                if (!reader.TryRead(out byte formatIndicator) ||
                    formatIndicator > 1)
                {
                    layout = MqttPublishPropertyLayout.Invalid;
                    return false;
                }

                payloadFormatIndicator =
                    (MqttPayloadFormatIndicator)formatIndicator;
            }
            else if (!Mqtt5PropertyLayout.TrySkip(identifier, ref reader))
            {
                layout = MqttPublishPropertyLayout.Invalid;
                return false;
            }

            int propertyLength = checked((int)(reader.Consumed - start));
            switch (identifier)
            {
                case Mqtt5PropertyId.PayloadFormatIndicator:
                    lengthWithoutMessageExpiry += propertyLength;
                    break;
                case Mqtt5PropertyId.MessageExpiryInterval:
                    hasMessageExpiry = true;
                    break;
                case Mqtt5PropertyId.SubscriptionIdentifier:
                    hasSubscriptionIdentifier = true;
                    lengthWithoutMessageExpiry += propertyLength;
                    break;
                case Mqtt5PropertyId.TopicAlias:
                    hasTopicAlias = true;
                    lengthWithoutMessageExpiry += propertyLength;
                    break;
                default:
                    lengthWithoutMessageExpiry += propertyLength;
                    break;
            }
        }

        layout = new MqttPublishPropertyLayout(
            true,
            hasMessageExpiry,
            hasSubscriptionIdentifier,
            hasTopicAlias,
            lengthWithoutMessageExpiry,
            payloadFormatIndicator);
        return true;
    }

    /// <summary>
    /// 写出属性并替换或移除消息过期间隔。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="properties">属性段。</param>
    /// <param name="layout">属性布局。</param>
    /// <param name="messageExpiryInterval">消息过期间隔。</param>
    public static void WriteWithoutMessageExpiry(
        IBufferWriter<byte> writer,
        ReadOnlySequence<byte> properties,
        in MqttPublishPropertyLayout layout,
        uint? messageExpiryInterval)
    {
        if (!layout.IsValid)
        {
            throw new ArgumentException("The MQTT PUBLISH properties are invalid.");
        }

        SequenceReader<byte> reader = new(properties);
        while (reader.Remaining > 0)
        {
            long start = reader.Consumed;
            if (!reader.TryRead(out byte identifier) ||
                !Mqtt5PropertyLayout.TrySkip(identifier, ref reader))
            {
                throw new ArgumentException("The MQTT PUBLISH properties are invalid.");
            }

            if (identifier == Mqtt5PropertyId.MessageExpiryInterval)
            {
                if (messageExpiryInterval.HasValue)
                {
                    WriteMessageExpiry(writer, messageExpiryInterval.Value);
                }

                continue;
            }

            WriteSequence(
                writer,
                properties.Slice(start, reader.Consumed - start));
        }

        if (messageExpiryInterval.HasValue && !layout.HasMessageExpiry)
        {
            WriteMessageExpiry(writer, messageExpiryInterval.Value);
        }
    }

    /// <summary>
    /// 写出属性并替换或移除消息过期间隔。
    /// </summary>
    /// <param name="destination">目标缓冲区。</param>
    /// <param name="properties">属性段。</param>
    /// <param name="layout">属性布局。</param>
    /// <param name="messageExpiryInterval">消息过期间隔。</param>
    /// <returns>写入目标缓冲区的字节数。</returns>
    public static int WriteWithoutMessageExpiry(
        Span<byte> destination,
        ReadOnlySequence<byte> properties,
        in MqttPublishPropertyLayout layout,
        uint? messageExpiryInterval)
    {
        if (!layout.IsValid)
        {
            throw new ArgumentException("The MQTT PUBLISH properties are invalid.");
        }

        SequenceReader<byte> reader = new(properties);
        int offset = 0;
        while (reader.Remaining > 0)
        {
            long start = reader.Consumed;
            if (!reader.TryRead(out byte identifier) ||
                !Mqtt5PropertyLayout.TrySkip(identifier, ref reader))
            {
                throw new ArgumentException("The MQTT PUBLISH properties are invalid.");
            }

            if (identifier == Mqtt5PropertyId.MessageExpiryInterval)
            {
                if (messageExpiryInterval.HasValue)
                {
                    offset += WriteMessageExpiry(
                        destination[offset..],
                        messageExpiryInterval.Value);
                }

                continue;
            }

            ReadOnlySequence<byte> property = properties.Slice(
                start,
                reader.Consumed - start);
            property.CopyTo(destination[offset..]);
            offset += checked((int)property.Length);
        }

        if (messageExpiryInterval.HasValue && !layout.HasMessageExpiry)
        {
            offset += WriteMessageExpiry(
                destination[offset..],
                messageExpiryInterval.Value);
        }

        return offset;
    }

    /// <summary>
    /// 写入一段序列。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="value">值。</param>
    private static void WriteSequence(
        IBufferWriter<byte> writer,
        ReadOnlySequence<byte> value)
    {
        foreach (ReadOnlyMemory<byte> segment in value)
        {
            ReadOnlySpan<byte> remaining = segment.Span;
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
    }

    /// <summary>
    /// 写入消息过期间隔属性。
    /// </summary>
    /// <param name="writer">写入器。</param>
    /// <param name="messageExpiryInterval">消息过期间隔。</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteMessageExpiry(
        IBufferWriter<byte> writer,
        uint messageExpiryInterval)
    {
        Span<byte> destination = writer.GetSpan(5);
        WriteMessageExpiry(destination, messageExpiryInterval);
        writer.Advance(5);
    }

    /// <summary>
    /// 写入消息过期间隔属性。
    /// </summary>
    /// <param name="destination">目标缓冲区。</param>
    /// <param name="messageExpiryInterval">消息过期间隔。</param>
    /// <returns>写入的字节数。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int WriteMessageExpiry(
        Span<byte> destination,
        uint messageExpiryInterval)
    {
        destination[0] = Mqtt5PropertyId.MessageExpiryInterval;
        BinaryPrimitives.WriteUInt32BigEndian(
            destination[1..],
            messageExpiryInterval);
        return 5;
    }
}
