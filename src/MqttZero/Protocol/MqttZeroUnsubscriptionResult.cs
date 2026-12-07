namespace MqttZero.Protocol;

/// <summary>
/// 一条退订请求的确认结果。
/// </summary>
/// <param name="TopicFilter">主题过滤器。</param>
/// <param name="ReasonCode">UNSUBACK 原因码。</param>
public readonly record struct MqttZeroUnsubscriptionResult(
    MqttZeroTopicFilter TopicFilter,
    MqttReasonCode ReasonCode)
{
    /// <summary>
    /// 获取退订是否成功。
    /// </summary>
    public bool Succeeded
    {
        get
        {
            return ReasonCode < MqttReasonCode.UnspecifiedError;
        }
    }
}
