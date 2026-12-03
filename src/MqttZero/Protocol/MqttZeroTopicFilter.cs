using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using System.Text.Json.Serialization;

namespace MqttZero.Protocol;

/// <summary>
/// 一个已经验证的 MQTT 主题过滤器。
/// </summary>
[JsonConverter(typeof(MqttZeroTopicFilterJsonConverter))]
public sealed class MqttZeroTopicFilter :
    IParsable<MqttZeroTopicFilter>,
    ISpanParsable<MqttZeroTopicFilter>,
    IEquatable<MqttZeroTopicFilter>,
    IComparable<MqttZeroTopicFilter>
{
    private const string SharedPrefix = "$share/";

    /// <summary>
    /// 初始化主题过滤器。
    /// </summary>
    /// <param name="value">完整的 MQTT 主题过滤器。</param>
    /// <exception cref="ArgumentNullException"><paramref name="value"/> 为 null。</exception>
    /// <exception cref="FormatException"><paramref name="value"/> 不是合法的 MQTT 主题过滤器。</exception>
    public MqttZeroTopicFilter(string value)
        : this(value, Analyze(value))
    {
    }

    /// <summary>
    /// 使用已完成的校验结果初始化主题过滤器。
    /// </summary>
    private MqttZeroTopicFilter(
        string value,
        (int MatchStart, string? SharedGroup) analysis)
    {
        Value = value;
        IsShared = analysis.SharedGroup != null;
        SharedGroup = analysis.SharedGroup;
        MatchFilter = analysis.MatchStart == 0
            ? value
            : value[analysis.MatchStart..];
    }

    /// <summary>
    /// 获取完整的原始主题过滤器。
    /// </summary>
    public string Value { get; }

    /// <summary>
    /// 获取是否为共享订阅过滤器。
    /// </summary>
    public bool IsShared { get; }

    /// <summary>
    /// 获取共享组名；非共享过滤器时为 null。
    /// </summary>
    public string? SharedGroup { get; }

    /// <summary>
    /// 获取用于主题匹配的过滤器；共享订阅已去除 <c>$share/{group}/</c> 前缀。
    /// </summary>
    public string MatchFilter { get; }

    /// <summary>
    /// 判断主题名是否匹配当前过滤器。
    /// </summary>
    /// <param name="topic">主题名。</param>
    /// <returns>匹配时为 <see langword="true"/>。</returns>
    public bool Matches(string topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        return Matches(topic.AsSpan());
    }

    /// <summary>
    /// 判断主题名是否匹配当前过滤器。
    /// </summary>
    /// <param name="topic">主题名。</param>
    /// <returns>匹配时为 <see langword="true"/>。</returns>
    public bool Matches(ReadOnlySpan<char> topic)
    {
        if (!IsValidTopicName(topic))
        {
            return false;
        }

        ReadOnlySpan<char> filter = MatchFilter.AsSpan();
        if (topic[0] == '$' &&
            (filter[0] == '#' || filter[0] == '+'))
        {
            return false;
        }

        int filterOffset = 0;
        int topicOffset = 0;
        while (true)
        {
            int filterSeparator = filter[filterOffset..].IndexOf('/');
            bool filterLast = filterSeparator < 0;
            int filterEnd = filterLast
                ? filter.Length
                : filterOffset + filterSeparator;
            ReadOnlySpan<char> filterLevel = filter[filterOffset..filterEnd];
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
                return filter[(filterEnd + 1)..].SequenceEqual("#");
            }

            filterOffset = filterEnd + 1;
            topicOffset = topicEnd + 1;
        }
    }

    /// <inheritdoc />
    public static MqttZeroTopicFilter Parse(
        string s,
        IFormatProvider? provider)
    {
        return new MqttZeroTopicFilter(s);
    }

    /// <inheritdoc />
    public static bool TryParse(
        string? s,
        IFormatProvider? provider,
        [MaybeNullWhen(false)] out MqttZeroTopicFilter result)
    {
        if (s == null)
        {
            result = null;
            return false;
        }

        return TryCreate(s, s.AsSpan(), provider, out result);
    }

    /// <inheritdoc />
    public static MqttZeroTopicFilter Parse(
        ReadOnlySpan<char> s,
        IFormatProvider? provider)
    {
        if (!TryParse(s, provider, out MqttZeroTopicFilter? result))
        {
            throw new FormatException(
                $"'{s.ToString()}' is not a valid MQTT topic filter.");
        }

        return result;
    }

    /// <inheritdoc />
    public static bool TryParse(
        ReadOnlySpan<char> s,
        IFormatProvider? provider,
        [MaybeNullWhen(false)] out MqttZeroTopicFilter result)
    {
        return TryCreate(s.ToString(), s, provider, out result);
    }

    /// <summary>
    /// 将字符串隐式转换为主题过滤器。
    /// </summary>
    /// <param name="value">完整主题过滤器。</param>
    public static implicit operator MqttZeroTopicFilter(string value)
    {
        return Parse(value, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc />
    public bool Equals(MqttZeroTopicFilter? other)
    {
        return other != null &&
            string.Equals(Value, other.Value, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override bool Equals(object? obj)
    {
        return obj is MqttZeroTopicFilter other && Equals(other);
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        return StringComparer.Ordinal.GetHashCode(Value);
    }

    /// <inheritdoc />
    public int CompareTo(MqttZeroTopicFilter? other)
    {
        return other == null
            ? 1
            : string.CompareOrdinal(Value, other.Value);
    }

    /// <summary>
    /// 判断两个主题过滤器是否相等。
    /// </summary>
    public static bool operator ==(
        MqttZeroTopicFilter? left,
        MqttZeroTopicFilter? right)
    {
        return Equals(left, right);
    }

    /// <summary>
    /// 判断两个主题过滤器是否不相等。
    /// </summary>
    public static bool operator !=(
        MqttZeroTopicFilter? left,
        MqttZeroTopicFilter? right)
    {
        return !Equals(left, right);
    }

    /// <summary>
    /// 按 ordinal 顺序比较主题过滤器。
    /// </summary>
    public static bool operator <(
        MqttZeroTopicFilter? left,
        MqttZeroTopicFilter? right)
    {
        return Comparer<MqttZeroTopicFilter>.Default.Compare(left, right) < 0;
    }

    /// <summary>
    /// 按 ordinal 顺序比较主题过滤器。
    /// </summary>
    public static bool operator <=(
        MqttZeroTopicFilter? left,
        MqttZeroTopicFilter? right)
    {
        return Comparer<MqttZeroTopicFilter>.Default.Compare(left, right) <= 0;
    }

    /// <summary>
    /// 按 ordinal 顺序比较主题过滤器。
    /// </summary>
    public static bool operator >(
        MqttZeroTopicFilter? left,
        MqttZeroTopicFilter? right)
    {
        return Comparer<MqttZeroTopicFilter>.Default.Compare(left, right) > 0;
    }

    /// <summary>
    /// 按 ordinal 顺序比较主题过滤器。
    /// </summary>
    public static bool operator >=(
        MqttZeroTopicFilter? left,
        MqttZeroTopicFilter? right)
    {
        return Comparer<MqttZeroTopicFilter>.Default.Compare(left, right) >= 0;
    }

    /// <inheritdoc />
    public override string ToString()
    {
        return Value;
    }

    /// <summary>
    /// 从已经转换为字符串的输入创建实例。
    /// </summary>
    private static bool TryCreate(
        string value,
        ReadOnlySpan<char> characters,
        IFormatProvider? provider,
        [MaybeNullWhen(false)] out MqttZeroTopicFilter result)
    {
        _ = provider;
        if (!TryAnalyze(
                characters,
                out int matchStart,
                out string? sharedGroup))
        {
            result = null;
            return false;
        }

        result = new MqttZeroTopicFilter(
            value,
            (matchStart, sharedGroup));
        return true;
    }

    /// <summary>
    /// 校验输入并返回构造结果。
    /// </summary>
    private static (int MatchStart, string? SharedGroup) Analyze(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        if (!TryAnalyze(value, out int matchStart, out string? sharedGroup))
        {
            throw new FormatException($"'{value}' is not a valid MQTT topic filter.");
        }

        return (matchStart, sharedGroup);
    }

    /// <summary>
    /// 校验并分析主题过滤器。
    /// </summary>
    private static bool TryAnalyze(
        ReadOnlySpan<char> value,
        out int matchStart,
        out string? sharedGroup)
    {
        matchStart = 0;
        sharedGroup = null;
        if (!IsValidMqttUtf16(value))
        {
            return false;
        }

        ReadOnlySpan<char> matchFilter = value;
        if (value.StartsWith(SharedPrefix.AsSpan(), StringComparison.Ordinal))
        {
            ReadOnlySpan<char> rest = value[SharedPrefix.Length..];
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

            matchStart = SharedPrefix.Length + separator + 1;
            matchFilter = value[matchStart..];
            sharedGroup = group.ToString();
        }

        return !matchFilter.IsEmpty && IsValidFilterLevels(matchFilter);
    }

    /// <summary>
    /// 校验过滤器的层级和通配符位置。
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
