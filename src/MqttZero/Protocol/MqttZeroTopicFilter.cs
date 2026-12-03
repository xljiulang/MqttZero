using System.Buffers;
using System.Text;

namespace MqttZero.Protocol;

/// <summary>
/// 主题过滤器与主题名的匹配工具。
/// </summary>
public static class MqttZeroTopicFilter
{
    private const string SharedPrefix = "$share/";

    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    /// <summary>
    /// 判断主题过滤器是否符合 MQTT 语法。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <returns>合法时为 <see langword="true"/>。</returns>
    public static bool IsValid(string topicFilter)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        byte[] bytes;
        try
        {
            bytes = StrictUtf8.GetBytes(topicFilter);
        }
        catch (EncoderFallbackException)
        {
            return false;
        }

        return MqttZeroProtocolValidator.IsValidTopicFilter(
            new ReadOnlySequence<byte>(bytes));
    }

    /// <summary>
    /// 判断主题过滤器是否使用共享订阅前缀。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <returns>使用共享订阅前缀时为 <see langword="true"/>。</returns>
    public static bool IsShared(string topicFilter)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        return topicFilter.StartsWith(SharedPrefix, StringComparison.Ordinal);
    }

    /// <summary>
    /// 去掉共享订阅前缀，返回内部主题过滤器。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <returns>内部主题过滤器；非共享或格式非法时返回原值。</returns>
    public static string Normalize(string topicFilter)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        return TryNormalizeFilter(topicFilter, out ReadOnlySpan<char> filter)
            && !filter.SequenceEqual(topicFilter.AsSpan())
            ? filter.ToString()
            : topicFilter;
    }

    /// <summary>
    /// 解析并校验共享订阅的组名与内部主题过滤器。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="group">共享组名。</param>
    /// <param name="filter">内部主题过滤器。</param>
    /// <returns>共享组名和完整内部过滤器均合法时为 <see langword="true"/>。</returns>
    public static bool TryGetSharedGroup(
        string topicFilter,
        out string group,
        out string filter)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        group = string.Empty;
        filter = string.Empty;
        if (!TryNormalizeFilter(topicFilter, out ReadOnlySpan<char> normalized) ||
            normalized.SequenceEqual(topicFilter.AsSpan()))
        {
            return false;
        }

        ReadOnlySpan<char> rest = topicFilter.AsSpan(SharedPrefix.Length);
        int separator = rest.IndexOf('/');
        group = rest[..separator].ToString();
        filter = normalized.ToString();
        return true;
    }

    /// <summary>
    /// 判断合法主题名是否匹配合法主题过滤器。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="topic">主题名。</param>
    /// <returns>两者均合法且匹配时为 <see langword="true"/>。</returns>
    public static bool Matches(string topicFilter, string topic)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        ArgumentNullException.ThrowIfNull(topic);
        return Matches(topicFilter.AsSpan(), topic.AsSpan());
    }

    /// <summary>
    /// 判断合法主题名是否匹配合法主题过滤器。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="topic">主题名。</param>
    /// <returns>
    /// 两者均合法且匹配时为 <see langword="true"/>；非法过滤器或主题名返回
    /// <see langword="false"/>。单层通配符也匹配空主题层级。
    /// </returns>
    public static bool Matches(ReadOnlySpan<char> topicFilter, ReadOnlySpan<char> topic)
    {
        if (!TryNormalizeFilter(topicFilter, out topicFilter) ||
            !IsValidTopicName(topic))
        {
            return false;
        }

        if (topic[0] == '$' &&
            (topicFilter[0] == '#' || topicFilter[0] == '+'))
        {
            return false;
        }

        int filterOffset = 0;
        int topicOffset = 0;
        while (true)
        {
            int filterSeparator = topicFilter[filterOffset..].IndexOf('/');
            bool filterLast = filterSeparator < 0;
            int filterEnd = filterLast
                ? topicFilter.Length
                : filterOffset + filterSeparator;
            ReadOnlySpan<char> filterLevel = topicFilter[filterOffset..filterEnd];
            if (filterLevel.SequenceEqual("#"))
            {
                return true;
            }

            int topicSeparator = topic[topicOffset..].IndexOf('/');
            bool topicLast = topicSeparator < 0;
            int topicEnd = topicLast
                ? topic.Length
                : topicOffset + topicSeparator;
            ReadOnlySpan<char> topicLevel = topic[topicOffset..topicEnd];
            if (!filterLevel.SequenceEqual("+") &&
                !filterLevel.SequenceEqual(topicLevel))
            {
                return false;
            }

            if (filterLast && topicLast)
            {
                return true;
            }

            if (filterLast)
            {
                return false;
            }

            if (topicLast)
            {
                return topicFilter[(filterEnd + 1)..].SequenceEqual("#");
            }

            filterOffset = filterEnd + 1;
            topicOffset = topicEnd + 1;
        }
    }

    /// <summary>
    /// 去除共享订阅前缀并校验完整主题过滤器。
    /// </summary>
    private static bool TryNormalizeFilter(
        ReadOnlySpan<char> topicFilter,
        out ReadOnlySpan<char> normalized)
    {
        normalized = topicFilter;
        if (!IsValidMqttUtf16(topicFilter))
        {
            return false;
        }

        if (topicFilter.StartsWith(SharedPrefix.AsSpan(), StringComparison.Ordinal))
        {
            ReadOnlySpan<char> rest = topicFilter[SharedPrefix.Length..];
            int separator = rest.IndexOf('/');
            if (separator <= 0 || separator == rest.Length - 1)
            {
                return false;
            }

            ReadOnlySpan<char> group = rest[..separator];
            if (group.IndexOfAny('+', '#') >= 0)
            {
                return false;
            }

            topicFilter = rest[(separator + 1)..];
            normalized = topicFilter;
        }

        return !topicFilter.IsEmpty && IsValidFilterLevels(topicFilter);
    }

    /// <summary>
    /// 校验主题过滤器的层级和通配符位置。
    /// </summary>
    private static bool IsValidFilterLevels(ReadOnlySpan<char> topicFilter)
    {
        int levelStart = 0;
        while (true)
        {
            int separator = topicFilter[levelStart..].IndexOf('/');
            bool last = separator < 0;
            int levelEnd = last
                ? topicFilter.Length
                : levelStart + separator;
            ReadOnlySpan<char> level = topicFilter[levelStart..levelEnd];
            if (!level.IsEmpty)
            {
                int wildcard = level.IndexOfAny('+', '#');
                if (wildcard >= 0 &&
                    (level.Length != 1 ||
                        (level[0] == '#' && !last)))
                {
                    return false;
                }
            }

            if (last)
            {
                return true;
            }

            levelStart = levelEnd + 1;
        }
    }

    /// <summary>
    /// 校验可作为 MQTT 主题名的 UTF-16 文本。
    /// </summary>
    private static bool IsValidTopicName(ReadOnlySpan<char> topic)
    {
        return !topic.IsEmpty &&
            topic.IndexOfAny('+', '#') < 0 &&
            IsValidMqttUtf16(topic);
    }

    /// <summary>
    /// 校验 MQTT UTF-8 编码文本在 UTF-16 表示中的约束。
    /// </summary>
    private static bool IsValidMqttUtf16(ReadOnlySpan<char> value)
    {
        while (!value.IsEmpty)
        {
            if (value[0] == '\0' ||
                Rune.DecodeFromUtf16(
                    value,
                    out _,
                    out int consumed) != System.Buffers.OperationStatus.Done)
            {
                return false;
            }

            value = value[consumed..];
        }

        return true;
    }
}
