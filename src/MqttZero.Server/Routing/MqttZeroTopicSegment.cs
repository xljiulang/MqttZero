namespace MqttZero.Server.Routing;

/// <summary>
/// 主题中的一个段。
/// </summary>
internal readonly struct MqttZeroTopicSegment : IEquatable<MqttZeroTopicSegment>
{
    private readonly byte[] _bytes;

    /// <summary>
    /// 初始化 MqttZeroTopicSegment 的新实例。
    /// </summary>
    /// <param name="bytes">字节数。</param>
    private MqttZeroTopicSegment(byte[] bytes)
    {
        _bytes = bytes;
    }

    /// <summary>
    /// 获取或设置 Span。
    /// </summary>
    public ReadOnlySpan<byte> Span
    {
        get
        {
            return _bytes;
        }
    }

    /// <summary>
    /// 从。
    /// </summary>
    /// <param name="value">值。</param>
    public static MqttZeroTopicSegment From(ReadOnlySpan<byte> value)
    {
        return new MqttZeroTopicSegment(value.ToArray());
    }

    /// <summary>
    /// 处理 Equals 的逻辑。
    /// </summary>
    /// <param name="other">other。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public bool Equals(MqttZeroTopicSegment other)
    {
        return Span.SequenceEqual(other.Span);
    }

    /// <summary>
    /// 处理 Equals 的逻辑。
    /// </summary>
    /// <param name="obj">obj。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public override bool Equals(object? obj)
    {
        return obj is MqttZeroTopicSegment other && Equals(other);
    }

    /// <summary>
    /// 获取 Hash代码。
    /// </summary>
    /// <returns>计算得到的数值。</returns>
    public override int GetHashCode()
    {
        uint hash = 2166136261;
        for (int index = 0; index < _bytes.Length; index++)
        {
            hash = (hash ^ _bytes[index]) * 16777619;
        }

        return (int)hash;
    }
}
