namespace MqttZero.Client.Handlers;

/// <summary>
/// MQTT 主题过滤器匹配。
/// </summary>
internal static class MqttZeroClientTopicMatcher
{
    private const string SharedPrefix = "$share/";

    /// <summary>
    /// 去掉共享订阅前缀。
    /// </summary>
    public static string NormalizeFilter(string topicFilter)
    {
        if (!topicFilter.StartsWith(SharedPrefix, StringComparison.Ordinal))
        {
            return topicFilter;
        }

        ReadOnlySpan<char> rest = topicFilter.AsSpan(SharedPrefix.Length);
        int separator = rest.IndexOf('/');
        return separator < 0 ? string.Empty : rest[(separator + 1)..].ToString();
    }

    /// <summary>
    /// 判断是否为共享订阅过滤器。
    /// </summary>
    public static bool IsSharedTopicFilter(string topicFilter)
    {
        return topicFilter.StartsWith(SharedPrefix, StringComparison.Ordinal);
    }

    /// <summary>
    /// 判断主题是否匹配过滤器。
    /// </summary>
    public static bool Matches(string topicFilter, string topic)
    {
        string filter = NormalizeFilter(topicFilter);
        if (filter.Length == 0)
        {
            return false;
        }

        if (topic.StartsWith('$') &&
            (filter[0] == '#' || filter[0] == '+'))
        {
            return false;
        }

        ReadOnlySpan<char> filterSpan = filter.AsSpan();
        ReadOnlySpan<char> topicSpan = topic.AsSpan();
        while (true)
        {
            int filterSeparator = filterSpan.IndexOf('/');
            int topicSeparator = topicSpan.IndexOf('/');
            ReadOnlySpan<char> filterSegment = filterSeparator < 0
                ? filterSpan
                : filterSpan[..filterSeparator];
            ReadOnlySpan<char> topicSegment = topicSeparator < 0
                ? topicSpan
                : topicSpan[..topicSeparator];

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
                return filterSpan[(filterSeparator + 1)..].SequenceEqual("#");
            }

            if (filterSeparator < 0)
            {
                return false;
            }

            filterSpan = filterSpan[(filterSeparator + 1)..];
            topicSpan = topicSpan[(topicSeparator + 1)..];
        }
    }
}
