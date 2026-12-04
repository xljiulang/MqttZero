namespace MqttZero.Protocol;

/// <summary>
/// PUBLISH 属性的线格式布局：一次扫描即可得到过滤长度与关键属性是否存在。
/// </summary>
internal readonly struct MqttPublishPropertyLayout
{
    /// <summary>
    /// 初始化布局。
    /// </summary>
    /// <param name="isValid">属性段是否可解析。</param>
    /// <param name="hasMessageExpiry">是否包含消息过期间隔。</param>
    /// <param name="hasSubscriptionIdentifier">是否包含订阅标识符。</param>
    /// <param name="hasTopicAlias">是否包含主题别名。</param>
    /// <param name="lengthWithoutMessageExpiry">排除消息过期间隔后的编码长度。</param>
    /// <param name="payloadFormatIndicator">负载格式指示；未携带时为 null。</param>
    public MqttPublishPropertyLayout(
        bool isValid,
        bool hasMessageExpiry,
        bool hasSubscriptionIdentifier,
        bool hasTopicAlias,
        int lengthWithoutMessageExpiry,
        MqttPayloadFormatIndicator? payloadFormatIndicator)
    {
        IsValid = isValid;
        HasMessageExpiry = hasMessageExpiry;
        HasSubscriptionIdentifier = hasSubscriptionIdentifier;
        HasTopicAlias = hasTopicAlias;
        LengthWithoutMessageExpiry = lengthWithoutMessageExpiry;
        PayloadFormatIndicator = payloadFormatIndicator;
    }

    /// <summary>
    /// 获取无法解析的布局。
    /// </summary>
    public static MqttPublishPropertyLayout Invalid { get; } = new(false, false, false, false, 0, null);

    /// <summary>
    /// 获取属性段是否可解析。
    /// </summary>
    public bool IsValid { get; }

    /// <summary>
    /// 获取是否包含消息过期间隔。
    /// </summary>
    public bool HasMessageExpiry { get; }

    /// <summary>
    /// 获取是否包含订阅标识符。
    /// </summary>
    public bool HasSubscriptionIdentifier { get; }

    /// <summary>
    /// 获取是否包含主题别名。
    /// </summary>
    public bool HasTopicAlias { get; }

    /// <summary>
    /// 获取排除消息过期间隔后的编码长度。
    /// </summary>
    public int LengthWithoutMessageExpiry { get; }

    /// <summary>
    /// 获取负载格式指示；属性段未携带时为 null。
    /// </summary>
    public MqttPayloadFormatIndicator? PayloadFormatIndicator { get; }
}
