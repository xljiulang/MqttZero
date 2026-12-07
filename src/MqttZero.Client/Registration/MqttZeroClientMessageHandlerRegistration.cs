namespace MqttZero.Client.Registration;

/// <summary>
/// 一条“过滤器 → handler”注册。
/// </summary>
internal abstract class MqttZeroClientMessageHandlerRegistration
{
    /// <summary>
    /// 获取注册对应的订阅请求。
    /// </summary>
    public required MqttZeroClientSubscriptionOptions Subscription { get; init; }
}
