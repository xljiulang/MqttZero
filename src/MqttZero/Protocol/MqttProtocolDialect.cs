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
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持原因码。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsReasonCodes(this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持会话过期。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsSessionExpiry(this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持共享订阅。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsSharedSubscriptions(
        this MqttProtocolVersion version)
    {
        _ = version;
        return true;
    }

    /// <summary>
    /// 判断是否支持订阅选项。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsSubscriptionOptions(
        this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持主题别名。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsTopicAlias(this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持订阅标识符。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsSubscriptionIdentifiers(
        this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持接收上限。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsReceiveMaximum(
        this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持遗嘱延迟。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsWillDelay(this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }

    /// <summary>
    /// 判断是否支持增强认证。
    /// </summary>
    /// <param name="version">协议版本。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    public static bool SupportsAuthentication(
        this MqttProtocolVersion version)
    {
        return version != MqttProtocolVersion.V311;
    }
}
