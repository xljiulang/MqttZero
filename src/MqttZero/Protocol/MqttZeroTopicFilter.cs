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
        return TryGetSharedGroup(topicFilter, out _, out string? filter)
            ? filter
            : topicFilter;
    }

    /// <summary>
    /// 解析共享订阅的组名与内部主题过滤器。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="group">共享组名。</param>
    /// <param name="filter">内部主题过滤器。</param>
    /// <returns>格式正确时为 <see langword="true"/>。</returns>
    public static bool TryGetSharedGroup(
        string topicFilter,
        out string group,
        out string filter)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        group = string.Empty;
        filter = string.Empty;
        if (!topicFilter.StartsWith(SharedPrefix, StringComparison.Ordinal))
        {
            return false;
        }

        ReadOnlySpan<char> rest = topicFilter.AsSpan(SharedPrefix.Length);
        int separator = rest.IndexOf('/');
        if (separator <= 0 || separator == rest.Length - 1)
        {
            return false;
        }

        group = rest[..separator].ToString();
        filter = rest[(separator + 1)..].ToString();
        return true;
    }

    /// <summary>
    /// 判断主题是否匹配主题过滤器。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="topic">主题名。</param>
    /// <returns>匹配时为 <see langword="true"/>。</returns>
    public static bool Matches(string topicFilter, string topic)
    {
        ArgumentNullException.ThrowIfNull(topicFilter);
        ArgumentNullException.ThrowIfNull(topic);
        return Matches(topicFilter.AsSpan(), topic.AsSpan());
    }

    /// <summary>
    /// 判断主题是否匹配主题过滤器。
    /// </summary>
    /// <param name="topicFilter">主题过滤器。</param>
    /// <param name="topic">主题名。</param>
    /// <returns>匹配时为 <see langword="true"/>。</returns>
    public static bool Matches(ReadOnlySpan<char> topicFilter, ReadOnlySpan<char> topic)
    {
        if (topicFilter.IsEmpty || topic.IsEmpty)
        {
            return false;
        }

        if (topicFilter.StartsWith(SharedPrefix))
        {
            ReadOnlySpan<char> rest = topicFilter[SharedPrefix.Length..];
            int separator = rest.IndexOf('/');
            if (separator <= 0 || separator == rest.Length - 1)
            {
                return false;
            }

            topicFilter = rest[(separator + 1)..];
        }

        if (topic[0] == '$' && (topicFilter[0] == '#' || topicFilter[0] == '+'))
        {
            return false;
        }

        while (true)
        {
            int filterSeparator = topicFilter.IndexOf('/');
            int topicSeparator = topic.IndexOf('/');
            ReadOnlySpan<char> filterSegment = filterSeparator < 0
                ? topicFilter
                : topicFilter[..filterSeparator];
            ReadOnlySpan<char> topicSegment = topicSeparator < 0
                ? topic
                : topic[..topicSeparator];

            if (filterSegment.SequenceEqual("#"))
            {
                return true;
            }

            if (!filterSegment.SequenceEqual("+") &&
                !filterSegment.SequenceEqual(topicSegment))
            {
                return false;
            }

            if (filterSeparator < 0 && topicSeparator < 0)
            {
                return true;
            }

            if (topicSeparator < 0)
            {
                return topicFilter[(filterSeparator + 1)..].SequenceEqual("#");
            }

            if (filterSeparator < 0)
            {
                return false;
            }

            topicFilter = topicFilter[(filterSeparator + 1)..];
            topic = topic[(topicSeparator + 1)..];
        }
    }
}
