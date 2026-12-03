using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 一条退订请求的确认结果。
/// </summary>
/// <param name="TopicFilter">主题过滤器。</param>
/// <param name="ReasonCode">UNSUBACK 原因码；MQTT 3.1.1 成功为 Success。</param>
public readonly record struct MqttZeroClientUnsubscribeResult(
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
