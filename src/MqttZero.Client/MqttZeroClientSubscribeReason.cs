using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 一条订阅请求的确认结果。
/// </summary>
/// <param name="TopicFilter">主题过滤器。</param>
/// <param name="ReasonCode">SUBACK 返回的原因码或授予的服务质量等级。</param>
public readonly record struct MqttZeroClientSubscribeReason(
    MqttZeroTopicFilter TopicFilter,
    byte ReasonCode)
{
    /// <summary>
    /// 获取订阅是否被接受。
    /// </summary>
    public bool Succeeded
    {
        get
        {
            return ReasonCode < 0x80;
        }
    }
}
