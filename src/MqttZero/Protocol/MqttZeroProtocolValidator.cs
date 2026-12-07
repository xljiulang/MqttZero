using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;

namespace MqttZero.Protocol;

/// <summary>
/// 主题名、主题过滤器、原因码与 UTF-8 校验。
/// </summary>
internal static class MqttZeroProtocolValidator
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    /// <summary>
    /// 判断 UTF-8 序列是否为非空且不含通配符的 MQTT Topic Name。
    /// </summary>
    /// <param name="topic">主题。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidTopicName(ReadOnlySequence<byte> topic)
    {
        if (topic.IsEmpty || topic.Length > ushort.MaxValue)
        {
            return false;
        }

        if (topic.IsSingleSegment)
        {
            return IsValidTopicNameBuffer(topic.FirstSpan);
        }

        foreach (ReadOnlyMemory<byte> segment in topic)
        {
            if (segment.Span.IndexOfAny((byte)'+', (byte)'#') >= 0)
            {
                return false;
            }
        }

        return IsValidUtf8(topic);
    }

    /// <summary>
    /// 判断字符跨度是否为可编码到 MQTT UTF-8 字段的主题名。
    /// </summary>
    /// <param name="topic">主题名。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidTopicName(ReadOnlySpan<char> topic)
    {
        return !topic.IsEmpty &&
            topic.IndexOfAny('+', '#') < 0 &&
            TryGetUtf8ByteCount(topic, out int byteCount) &&
            byteCount <= ushort.MaxValue;
    }

    /// <summary>
    /// 判断字符串是否为可编码到 MQTT UTF-8 字段的主题名。
    /// </summary>
    /// <param name="topic">主题名。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidTopicName(string? topic)
    {
        return topic != null && IsValidTopicName(topic.AsSpan());
    }

    /// <summary>
    /// 校验单个 UTF-8 主题名缓冲区。
    /// </summary>
    /// <param name="topic">主题名。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool IsValidTopicNameBuffer(ReadOnlySpan<byte> topic)
    {
        if (topic.IsEmpty || !IsValidUtf8(topic))
        {
            return false;
        }

        return topic.IndexOfAny((byte)'+', (byte)'#') < 0;
    }

    /// <summary>
    /// 校验可选 MQTT UTF-8 字符串。
    /// </summary>
    /// <param name="value">字符串。</param>
    /// <param name="parameterName">参数名。</param>
    /// <param name="allowEmpty">是否允许空字符串。</param>
    public static void ValidateUtf8String(
        string? value,
        string parameterName,
        bool allowEmpty = true)
    {
        if (value == null)
        {
            return;
        }

        if (!allowEmpty && value.Length == 0)
        {
            throw new ArgumentException(
                "The MQTT UTF-8 string cannot be empty.",
                parameterName);
        }

        if (!TryGetUtf8ByteCount(value, out int byteCount))
        {
            throw new ArgumentException(
                value.Contains('\0', StringComparison.Ordinal)
                    ? "The MQTT UTF-8 string cannot contain NUL."
                    : "The MQTT UTF-8 string contains invalid Unicode.",
                parameterName);
        }

        if (byteCount > ushort.MaxValue)
        {
            throw new ArgumentException(
                "The MQTT UTF-8 string cannot exceed 65535 bytes.",
                parameterName);
        }
    }

    /// <summary>
    /// 校验 MQTT Topic Name。
    /// </summary>
    /// <param name="value">主题名称。</param>
    /// <param name="parameterName">参数名。</param>
    public static void ValidateTopicName(
        string? value,
        string parameterName)
    {
        ValidateUtf8String(value, parameterName, allowEmpty: false);
        if (value != null &&
            value.AsSpan().IndexOfAny('+', '#') >= 0)
        {
            throw new ArgumentException(
                "The MQTT topic name cannot contain wildcard characters.",
                parameterName);
        }
    }

    /// <summary>
    /// 校验服务端或客户端发布属性中的 MQTT UTF-8 字符串。
    /// </summary>
    /// <param name="properties">发布属性。</param>
    /// <param name="parameterName">参数名。</param>
    public static void ValidatePublishProperties(
        MqttPublishProperties properties,
        string parameterName)
    {
        ArgumentNullException.ThrowIfNull(properties);
        ValidateUtf8String(
            properties.ContentType,
            parameterName);
        ValidateTopicName(
            properties.ResponseTopic,
            parameterName);
        for (int index = 0; index < properties.UserProperties.Count; index++)
        {
            MqttUserProperty property = properties.UserProperties[index];
            ValidateUtf8String(property.Name, parameterName);
            ValidateUtf8String(property.Value, parameterName);
        }
    }

    /// <summary>
    /// 校验客户端或服务端发起的发布消息。
    /// </summary>
    /// <param name="message">发布消息。</param>
    /// <param name="parameterName">参数名。</param>
    /// <param name="protocolVersion">协议版本。</param>
    public static void ValidatePublishMessage(
        MqttZeroPublishMessage message,
        string parameterName,
        MqttProtocolVersion protocolVersion)
    {
        ArgumentNullException.ThrowIfNull(message);
        ValidateTopicName(message.Topic, parameterName);
        if (protocolVersion != MqttProtocolVersion.V500)
        {
            return;
        }

        ValidatePublishProperties(message.Properties, parameterName);
        if (message.Properties.PayloadFormatIndicator ==
                MqttPayloadFormatIndicator.Utf8 &&
            !IsValidUtf8(message.Payload))
        {
            throw new ArgumentException(
                "The MQTT payload is not valid UTF-8.",
                parameterName);
        }
    }

    /// <summary>
    /// 判断已验证的主题过滤器是否使用共享订阅前缀。
    /// </summary>
    /// <param name="topicFilter">UTF-8 主题过滤器。</param>
    /// <returns>带非空共享组和匹配过滤器时为 <see langword="true"/>。</returns>
    public static bool IsSharedTopicFilter(
        in ReadOnlySequence<byte> topicFilter)
    {
        SequenceReader<byte> reader = new(topicFilter);
        ReadOnlySpan<byte> prefix = "$share/"u8;
        foreach (byte expected in prefix)
        {
            if (!reader.TryRead(out byte actual) ||
                actual != expected)
            {
                return false;
            }
        }

        int groupBytes = 0;
        while (reader.TryRead(out byte current))
        {
            if (current == (byte)'/')
            {
                return groupBytes > 0 && reader.Remaining > 0;
            }

            groupBytes++;
        }

        return false;
    }

    /// <summary>
    /// 校验 SUBSCRIBE 中已强类型化的订阅选项。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="noLocal">是否禁止本地回送。</param>
    /// <param name="parameterName">参数名。</param>
    public static void ValidateSubscriptionOptions(
        MqttZeroTopicFilter topicFilter,
        bool noLocal,
        string parameterName)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        if (noLocal && topicFilter.IsShared)
        {
            throw new ArgumentException(
                "A shared subscription cannot set NoLocal.",
                parameterName);
        }
    }

    /// <summary>
    /// 校验 UTF-8 主题过滤器的强类型化订阅选项。
    /// </summary>
    /// <param name="topicFilter">UTF-8 主题过滤器。</param>
    /// <param name="noLocal">是否禁止本地回送。</param>
    /// <param name="parameterName">参数名。</param>
    public static void ValidateSubscriptionOptions(
        in ReadOnlySequence<byte> topicFilter,
        bool noLocal,
        string parameterName)
    {
        if (!IsValidSubscriptionOptions(topicFilter, noLocal))
        {
            throw new ArgumentException(
                "A shared subscription cannot set NoLocal.",
                parameterName);
        }
    }

    /// <summary>
    /// 判断 UTF-8 主题过滤器的订阅选项是否合法。
    /// </summary>
    /// <param name="topicFilter">UTF-8 主题过滤器。</param>
    /// <param name="noLocal">是否禁止本地回送。</param>
    /// <returns>合法时为 <see langword="true"/>。</returns>
    public static bool IsValidSubscriptionOptions(
        in ReadOnlySequence<byte> topicFilter,
        bool noLocal)
    {
        return !noLocal || !IsSharedTopicFilter(topicFilter);
    }

    /// <summary>
    /// 判断 UTF-8 序列是否为合法 MQTT Topic Filter。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidTopicFilter(ReadOnlySequence<byte> topicFilter)
    {
        if (topicFilter.IsEmpty ||
            topicFilter.Length > ushort.MaxValue)
        {
            return false;
        }

        if (topicFilter.IsSingleSegment)
        {
            return IsValidTopicFilterBuffer(topicFilter.FirstSpan);
        }

        if (!IsValidUtf8(topicFilter))
        {
            return false;
        }

        SequenceReader<byte> reader = new(topicFilter);
        if (HasSharedPrefix(topicFilter))
        {
            reader.Advance("$share/".Length);
            int groupBytes = 0;
            while (true)
            {
                if (!reader.TryRead(out byte current))
                {
                    return false;
                }

                if (current == (byte)'/')
                {
                    break;
                }

                if (current == (byte)'+' || current == (byte)'#')
                {
                    return false;
                }

                groupBytes++;
            }

            if (groupBytes == 0 || reader.End)
            {
                return false;
            }
        }

        return IsValidTopicFilterLevels(ref reader);
    }

    /// <summary>
    /// 判断原因码是否允许出现在 PUBACK 或 PUBREC 中。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidPubAckReasonCode(MqttReasonCode reasonCode)
    {
        return reasonCode is
            MqttReasonCode.Success or
            MqttReasonCode.NoMatchingSubscribers or
            MqttReasonCode.UnspecifiedError or
            MqttReasonCode.ImplementationSpecificError or
            MqttReasonCode.NotAuthorized or
            MqttReasonCode.TopicNameInvalid or
            MqttReasonCode.PacketIdentifierInUse or
            MqttReasonCode.ReceiveMaximumExceeded or
            MqttReasonCode.QuotaExceeded or
            MqttReasonCode.PayloadFormatInvalid;
    }

    /// <summary>
    /// 判断原因码是否允许出现在 PUBREL 或 PUBCOMP 中。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidPubRelReasonCode(MqttReasonCode reasonCode)
    {
        return reasonCode is
            MqttReasonCode.Success or
            MqttReasonCode.PacketIdentifierNotFound;
    }

    /// <summary>
    /// 判断原因码是否允许出现在 CONNACK 中。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidConnAckReasonCode(MqttReasonCode reasonCode)
    {
        return reasonCode is
            MqttReasonCode.Success or
            MqttReasonCode.UnspecifiedError or
            MqttReasonCode.MalformedPacket or
            MqttReasonCode.ProtocolError or
            MqttReasonCode.ImplementationSpecificError or
            MqttReasonCode.UnsupportedProtocolVersion or
            MqttReasonCode.ClientIdentifierNotValid or
            MqttReasonCode.BadUserNameOrPassword or
            MqttReasonCode.NotAuthorized or
            MqttReasonCode.ServerUnavailable or
            MqttReasonCode.ServerBusy or
            MqttReasonCode.Banned or
            MqttReasonCode.BadAuthenticationMethod or
            MqttReasonCode.TopicNameInvalid or
            MqttReasonCode.PacketTooLarge or
            MqttReasonCode.QuotaExceeded or
            MqttReasonCode.PayloadFormatInvalid or
            MqttReasonCode.UseAnotherServer or
            MqttReasonCode.ServerMoved or
            MqttReasonCode.ConnectionRateExceeded;
    }

    /// <summary>
    /// 判断原因码是否允许出现在 DISCONNECT 中。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidDisconnectReasonCode(MqttReasonCode reasonCode)
    {
        return reasonCode is
            MqttReasonCode.Success or
            MqttReasonCode.DisconnectWithWill or
            MqttReasonCode.UnspecifiedError or
            MqttReasonCode.MalformedPacket or
            MqttReasonCode.ProtocolError or
            MqttReasonCode.ImplementationSpecificError or
            MqttReasonCode.NotAuthorized or
            MqttReasonCode.BadAuthenticationMethod or
            MqttReasonCode.ServerBusy or
            MqttReasonCode.ServerShuttingDown or
            MqttReasonCode.KeepAliveTimeout or
            MqttReasonCode.SessionTakenOver or
            MqttReasonCode.TopicFilterInvalid or
            MqttReasonCode.TopicNameInvalid or
            MqttReasonCode.ReceiveMaximumExceeded or
            MqttReasonCode.TopicAliasInvalid or
            MqttReasonCode.PacketTooLarge or
            MqttReasonCode.MessageRateTooHigh or
            MqttReasonCode.QuotaExceeded or
            MqttReasonCode.AdministrativeAction or
            MqttReasonCode.PayloadFormatInvalid or
            MqttReasonCode.RetainNotSupported or
            MqttReasonCode.QosNotSupported or
            MqttReasonCode.UseAnotherServer or
            MqttReasonCode.ServerMoved or
            MqttReasonCode.SharedSubscriptionsNotSupported or
            MqttReasonCode.ConnectionRateExceeded or
            (MqttReasonCode)0xA0 or
            (MqttReasonCode)0xA1 or
            (MqttReasonCode)0xA2;
    }

    /// <summary>
    /// 判断原因码是否允许出现在 SUBACK 中。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidSubAckReasonCode(byte reasonCode)
    {
        return reasonCode is
            0x00 or 0x01 or 0x02 or 0x80 or 0x83 or 0x87 or 0x8F or 0x91 or 0x97 or
            0x9E or 0xA1 or 0xA2;
    }

    /// <summary>
    /// 判断原因码是否允许出现在 UNSUBACK 中。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidUnsubAckReasonCode(byte reasonCode)
    {
        return reasonCode is 0x00 or 0x11 or 0x80 or 0x83 or 0x87 or 0x8F or 0x91;
    }

    /// <summary>
    /// 校验单个 UTF-8 缓冲区中的 Topic Filter 语法。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool IsValidTopicFilterBuffer(ReadOnlySpan<byte> topicFilter)
    {
        if (!IsValidUtf8(topicFilter))
        {
            return false;
        }

        if (topicFilter.StartsWith("$share/"u8))
        {
            ReadOnlySpan<byte> remainder = topicFilter["$share/".Length..];
            int separator = remainder.IndexOf((byte)'/');
            if (separator <= 0 || separator == remainder.Length - 1)
            {
                return false;
            }

            ReadOnlySpan<byte> shareName = remainder[..separator];
            if (shareName.IndexOfAny((byte)'+', (byte)'#') >= 0)
            {
                return false;
            }

            topicFilter = remainder[(separator + 1)..];
        }

        int levelStart = 0;
        for (int index = 0; index <= topicFilter.Length; index++)
        {
            if (index < topicFilter.Length && topicFilter[index] != (byte)'/')
            {
                continue;
            }

            ReadOnlySpan<byte> level = topicFilter[levelStart..index];
            if (level.Length > 0 &&
                level[0] == (byte)'#')
            {
                if (level.Length != 1 || index != topicFilter.Length)
                {
                    return false;
                }
            }
            else if (level.Length > 0 &&
                level[0] == (byte)'+')
            {
                if (level.Length != 1)
                {
                    return false;
                }
            }
            else if (level.Length > 0 &&
                level.IndexOfAny((byte)'+', (byte)'#') >= 0)
            {
                return false;
            }

            levelStart = index + 1;
        }

        return true;
    }

    /// <summary>
    /// 判断主题过滤器是否以共享订阅前缀开头。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <returns>以 <c>$share/</c> 开头时为 <see langword="true"/>。</returns>
    private static bool HasSharedPrefix(ReadOnlySequence<byte> topicFilter)
    {
        SequenceReader<byte> reader = new(topicFilter);
        foreach (byte expected in "$share/"u8)
        {
            if (!reader.TryRead(out byte actual) || actual != expected)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// 校验主题过滤器的层级与通配符位置。
    /// </summary>
    /// <param name="reader">主题过滤器读取器。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    private static bool IsValidTopicFilterLevels(ref SequenceReader<byte> reader)
    {
        while (true)
        {
            int levelLength = 0;
            int wildcardIndex = -1;
            byte wildcard = 0;
            bool hasSeparator = false;
            while (reader.TryRead(out byte current))
            {
                if (current == (byte)'/')
                {
                    hasSeparator = true;
                    break;
                }

                if (current == (byte)'+' || current == (byte)'#')
                {
                    if (wildcardIndex >= 0)
                    {
                        return false;
                    }

                    wildcardIndex = levelLength;
                    wildcard = current;
                }

                levelLength++;
            }

            if (wildcardIndex >= 0)
            {
                if (levelLength != 1)
                {
                    return false;
                }

                if (wildcard == (byte)'#' && hasSeparator)
                {
                    return false;
                }
            }

            if (!hasSeparator)
            {
                return true;
            }
        }
    }

    /// <summary>
    /// 计算缓冲区末尾不完整 UTF-8 序列的字节数。
    /// </summary>
    /// <param name="value">UTF-8 字节。</param>
    /// <returns>截断序列的字节数；没有截断时为 0。</returns>
    private static int CountIncompleteTail(ReadOnlySpan<byte> value)
    {
        int limit = Math.Min(4, value.Length);
        for (int index = 1; index <= limit; index++)
        {
            byte current = value[^index];
            if ((current & 0xC0) == 0x80)
            {
                continue;
            }

            int expected = current switch
            {
                < 0x80 => 1,
                >= 0xF0 => 4,
                >= 0xE0 => 3,
                >= 0xC0 => 2,
                _ => 0
            };
            return expected > index ? index : 0;
        }

        return 0;
    }

    /// <summary>
    /// 判断字节序列是否为不含 NUL 的合法 MQTT UTF-8。
    /// </summary>
    /// <param name="value">值。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool IsValidUtf8(ReadOnlySequence<byte> value)
    {
        if (value.IsEmpty)
        {
            return true;
        }

        if (value.IsSingleSegment)
        {
            return IsValidUtf8(value.FirstSpan);
        }

        Span<byte> carry = stackalloc byte[4];
        int carryLength = 0;
        foreach (ReadOnlyMemory<byte> memory in value)
        {
            ReadOnlySpan<byte> span = memory.Span;
            if (span.IsEmpty)
            {
                continue;
            }

            if (span.IndexOf((byte)0) >= 0)
            {
                return false;
            }

            int offset = 0;
            while (carryLength > 0 && offset < span.Length)
            {
                carry[carryLength++] = span[offset++];
                OperationStatus status = Rune.DecodeFromUtf8(
                    carry[..carryLength],
                    out _,
                    out int consumed);
                if (status == OperationStatus.NeedMoreData)
                {
                    if (carryLength == 4)
                    {
                        return false;
                    }

                    continue;
                }

                if (status != OperationStatus.Done || consumed != carryLength)
                {
                    return false;
                }

                carryLength = 0;
            }

            if (carryLength > 0 || offset == span.Length)
            {
                continue;
            }

            ReadOnlySpan<byte> rest = span[offset..];
            if (Utf8.IsValid(rest))
            {
                continue;
            }

            if (Rune.DecodeLastFromUtf8(rest, out _, out _) != OperationStatus.NeedMoreData)
            {
                return false;
            }

            int tail = CountIncompleteTail(rest);
            if (tail <= 0 || !Utf8.IsValid(rest[..^tail]))
            {
                return false;
            }

            rest[^tail..].CopyTo(carry);
            carryLength = tail;
        }

        return carryLength == 0;
    }

    /// <summary>
    /// 判断单个缓冲区是否可编码为 MQTT UTF-8 字符串。
    /// </summary>
    /// <param name="value">UTF-8 字节。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsValidUtf8(ReadOnlySpan<byte> value)
    {
        return value.IndexOf((byte)0) < 0 &&
            Utf8.IsValid(value);
    }

    /// <summary>
    /// 使用 BCL 严格解码 UTF-16，并返回对应 UTF-8 的字节数。
    /// </summary>
    /// <param name="value">字符串。</param>
    /// <param name="byteCount">UTF-8 字节数。</param>
    /// <returns>字符串不含 NUL 且是合法 Unicode 时为 <see langword="true"/>。</returns>
    public static bool TryGetUtf8ByteCount(
        ReadOnlySpan<char> value,
        out int byteCount)
    {
        byteCount = 0;
        int offset = 0;
        while (offset < value.Length)
        {
            OperationStatus status = Rune.DecodeFromUtf16(
                value[offset..],
                out Rune rune,
                out int consumed);
            if (status != OperationStatus.Done ||
                rune.Value == 0)
            {
                return false;
            }

            offset += consumed;
        }

        try
        {
            byteCount = StrictUtf8.GetByteCount(value);
            return true;
        }
        catch (EncoderFallbackException)
        {
            return false;
        }
    }
}
