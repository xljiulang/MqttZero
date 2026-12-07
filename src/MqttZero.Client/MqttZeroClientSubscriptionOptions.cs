using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 一条订阅请求。
/// </summary>
public sealed class MqttZeroClientSubscriptionOptions
{
    /// <summary>
    /// 获取或设置主题过滤器；共享订阅使用 <c>$share/{group}/{filter}</c>。
    /// </summary>
    public required MqttZeroTopicFilter TopicFilter { get; init; }

    /// <summary>
    /// 获取或设置请求的服务质量等级。
    /// </summary>
    public MqttQualityOfServiceLevel QualityOfServiceLevel { get; init; } = MqttQualityOfServiceLevel.AtLeastOnce;

    /// <summary>
    /// 获取或设置是否抑制该客户端自身的发布。
    /// </summary>
    public bool NoLocal { get; init; }

    /// <summary>
    /// 获取或设置是否保留发布端的 RETAIN 标志。
    /// </summary>
    public bool RetainAsPublished { get; init; }

    /// <summary>
    /// 获取或设置保留消息的投递方式。
    /// </summary>
    public MqttRetainHandling RetainHandling { get; init; } = MqttRetainHandling.SendAtSubscribe;

    /// <summary>
    /// 获取或设置订阅标识符；仅 MQTT 5.0 使用。
    /// </summary>
    public uint? SubscriptionIdentifier { get; init; }
}
