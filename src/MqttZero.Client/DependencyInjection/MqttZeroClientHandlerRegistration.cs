namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 一条“过滤器 → handler”注册。
/// </summary>
internal abstract class MqttZeroClientHandlerRegistration
{
    /// <summary>
    /// 获取注册对应的订阅请求。
    /// </summary>
    public required MqttZeroClientSubscription Subscription { get; init; }
}
