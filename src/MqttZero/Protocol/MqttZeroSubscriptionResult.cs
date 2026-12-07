namespace MqttZero.Protocol;

/// <summary>
/// 一条订阅请求的确认结果。
/// </summary>
/// <param name="TopicFilter">主题过滤器。</param>
/// <param name="QualityOfServiceLevel">授予的服务质量等级。</param>
/// <param name="ReasonCode">SUBACK 原因码。</param>
public readonly record struct MqttZeroSubscriptionResult(
    MqttZeroTopicFilter TopicFilter,
    MqttQualityOfServiceLevel QualityOfServiceLevel,
    MqttReasonCode ReasonCode)
{
    /// <summary>
    /// 获取订阅是否被接受。
    /// </summary>
    public bool Succeeded
    {
        get
        {
            return ReasonCode < MqttReasonCode.UnspecifiedError;
        }
    }
}
