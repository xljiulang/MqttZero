namespace MqttZero.Protocol;

/// <summary>
/// 按协议版本描述线格式与可用能力的差异。
/// </summary>
internal static class MqttProtocolDialect
{
    /// <summary>
    /// 判断是否支持属性段。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsProperties(this MqttProtocolVersion version)
    {
        return version == MqttProtocolVersion.V500;
    }

    /// <summary>
    /// 判断是否支持原因码。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsReasonCodes(this MqttProtocolVersion version)
    {
        return version == MqttProtocolVersion.V500;
    }

    /// <summary>
    /// 判断是否支持订阅选项。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsSubscriptionOptions(
        this MqttProtocolVersion version)
    {
        return version == MqttProtocolVersion.V500;
    }

    /// <summary>
    /// 判断是否支持主题别名。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsTopicAlias(this MqttProtocolVersion version)
    {
        return version == MqttProtocolVersion.V500;
    }

}
