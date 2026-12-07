using System.Buffers;
using MqttZero.Memory;

namespace MqttZero.Protocol;

/// <summary>
/// PUBLISH 属性的编解码实现。
/// </summary>
internal static class MqttPublishPropertiesCodec
{
    private static readonly MqttZeroBoundedObjectPool<FixedBufferWriter> WriterPool = new(256);

    /// <summary>
    /// 尝试解码。
    /// </summary>
    /// <param name="encodedProperties">已编码的属性段。</param>
    /// <param name="properties">属性。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="topicAlias">主题别名。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool TryDecode(
        ReadOnlySequence<byte> encodedProperties,
        out MqttPublishProperties properties,
        out IReadOnlyList<uint> subscriptionIdentifiers,
        out ushort? topicAlias)
    {
        if (encodedProperties.IsEmpty)
        {
            properties = MqttPublishProperties.Empty;
            subscriptionIdentifiers = Array.Empty<uint>();
            topicAlias = null;
            return true;
        }

        MqttPublishPacket packet = new();
        if (!Mqtt5PropertyReader.TryReadPublish(encodedProperties, packet))
        {
            properties = MqttPublishProperties.Empty;
            subscriptionIdentifiers = Array.Empty<uint>();
            topicAlias = null;
            return false;
        }

        properties = packet.Properties;
        subscriptionIdentifiers = packet.SubscriptionIdentifiers;
        topicAlias = packet.TopicAlias;
        return true;
    }

    /// <summary>
    /// 编码。
    /// </summary>
    /// <param name="properties">属性。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="topicAlias">主题别名。</param>
    /// <returns>只读字节序列。</returns>
    public static ReadOnlySequence<byte> Encode(
        MqttPublishProperties properties,
        IReadOnlyList<uint>? subscriptionIdentifiers = null,
        ushort? topicAlias = null)
    {
        if (ReferenceEquals(properties, MqttPublishProperties.Empty) &&
            (subscriptionIdentifiers == null || subscriptionIdentifiers.Count == 0) &&
            !topicAlias.HasValue)
        {
            return ReadOnlySequence<byte>.Empty;
        }

        IReadOnlyList<uint> identifiers =
            subscriptionIdentifiers ?? Array.Empty<uint>();
        int propertyLength = Mqtt5PropertyWriter.GetMessagePropertiesLength(
            properties,
            identifiers,
            topicAlias);
        ArrayBufferWriter<byte> writer = new(propertyLength + 4);
        Mqtt5PropertyWriter.WritePublishProperties(
            writer,
            properties,
            identifiers,
            topicAlias,
            propertyLength);
        int prefixLength = GetVariableByteIntegerLength(writer.WrittenSpan);
        return new ReadOnlySequence<byte>(writer.WrittenMemory[prefixLength..]);
    }

    /// <summary>
    /// 获取变长字节整数长度。
    /// </summary>
    /// <param name="value">值。</param>
    /// <returns>计算得到的数值。</returns>
    private static int GetVariableByteIntegerLength(ReadOnlySpan<byte> value)
    {
        for (int index = 0; index < Math.Min(value.Length, 4); index++)
        {
            if ((value[index] & 0x80) == 0)
            {
                return index + 1;
            }
        }

        throw new ArgumentException("The MQTT property length is invalid.", nameof(value));
    }

    /// <summary>
    /// 获取发布属性块的编码长度（不含变长前缀）。
    /// </summary>
    /// <param name="properties">属性。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="topicAlias">主题别名。</param>
    /// <returns>编码后的字节数。</returns>
    internal static int GetMessagePropertiesLength(
        MqttPublishProperties properties,
        IReadOnlyList<uint> subscriptionIdentifiers,
        ushort? topicAlias)
    {
        ArgumentNullException.ThrowIfNull(properties);
        ArgumentNullException.ThrowIfNull(subscriptionIdentifiers);
        return Mqtt5PropertyWriter.GetMessagePropertiesLength(
            properties,
            subscriptionIdentifiers,
            topicAlias);
    }

    /// <summary>
    /// 由属性对象与其编码长度推出属性块布局，避免再次扫描编码后的字节。
    /// </summary>
    /// <param name="properties">属性。</param>
    /// <param name="messagePropertiesLength">属性块编码长度（含消息过期间隔）。</param>
    /// <returns>属性块布局。</returns>
    internal static MqttPublishPropertyLayout GetMessagePropertyLayout(
        MqttPublishProperties properties,
        int messagePropertiesLength)
    {
        ArgumentNullException.ThrowIfNull(properties);
        bool hasMessageExpiry = properties.MessageExpiryInterval.HasValue;
        return new MqttPublishPropertyLayout(
            isValid: true,
            hasMessageExpiry,
            hasSubscriptionIdentifier: false,
            hasTopicAlias: false,
            hasMessageExpiry ? messagePropertiesLength - 5 : messagePropertiesLength,
            payloadFormatIndicator: properties.PayloadFormatIndicator);
    }

    /// <summary>
    /// 把发布属性编码为一个精确大小的数组（原始属性块，不含变长前缀）。
    /// </summary>
    /// <param name="properties">属性。</param>
    /// <returns>编码后的属性块；空属性返回空数组。</returns>
    internal static byte[] EncodeToArray(MqttPublishProperties properties)
    {
        ArgumentNullException.ThrowIfNull(properties);
        int length = GetMessagePropertiesLength(
            properties,
            Array.Empty<uint>(),
            null);
        if (length == 0)
        {
            return [];
        }

        byte[] buffer = new byte[length];
        _ = WriteMessageProperties(
            properties,
            Array.Empty<uint>(),
            null,
            buffer.AsMemory());
        return buffer;
    }

    /// <summary>
    /// 把发布属性写入指定缓冲区，返回写入的字节数（不含变长前缀）。
    /// </summary>
    /// <param name="properties">属性。</param>
    /// <param name="subscriptionIdentifiers">订阅标识符。</param>
    /// <param name="topicAlias">主题别名。</param>
    /// <param name="destination">目标缓冲区；长度即属性块长度。</param>
    /// <returns>写入的字节数。</returns>
    internal static int WriteMessageProperties(
        MqttPublishProperties properties,
        IReadOnlyList<uint> subscriptionIdentifiers,
        ushort? topicAlias,
        Memory<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(properties);
        ArgumentNullException.ThrowIfNull(subscriptionIdentifiers);
        int length = destination.Length;
        FixedBufferWriter writer = WriterPool.TryRent(
            out FixedBufferWriter? rented)
            ? rented
            : new FixedBufferWriter();
        writer.Reset(destination);
        try
        {
            Mqtt5PropertyWriter.WriteMessageProperties(
                ref writer,
                properties,
                subscriptionIdentifiers,
                topicAlias);
            if (writer.Written != length)
            {
                throw new InvalidOperationException(
                    "The encoded MQTT properties did not match their precomputed length.");
            }
        }
        finally
        {
            WriterPool.Return(writer);
        }

        return length;
    }

    /// <summary>
    /// 写入固定长度缓冲区的写入器。
    /// </summary>
    private sealed class FixedBufferWriter : IBufferWriter<byte>
    {
        private Memory<byte> _destination;
        private int _written;

        /// <summary>
        /// 重置写入器。
        /// </summary>
        /// <param name="destination">目标缓冲区。</param>
        public void Reset(Memory<byte> destination)
        {
            _destination = destination;
            _written = 0;
        }

        /// <summary>
        /// 获取已写入的字节数。
        /// </summary>
        public int Written
        {
            get
            {
                return _written;
            }
        }

        /// <inheritdoc />
        public void Advance(int count)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(count);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(
                count,
                _destination.Length - _written,
                nameof(count));
            _written += count;
        }

        /// <inheritdoc />
        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _destination[_written..];
        }

        /// <inheritdoc />
        public Span<byte> GetSpan(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _destination.Span[_written..];
        }

        /// <summary>
        /// 确保剩余容量足够。
        /// </summary>
        /// <param name="sizeHint">大小提示。</param>
        private void EnsureCapacity(int sizeHint)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(sizeHint);
            if (Math.Max(sizeHint, 1) > _destination.Length - _written)
            {
                throw new InvalidOperationException(
                    "The encoded MQTT properties exceeded their precomputed length.");
            }
        }
    }
}
