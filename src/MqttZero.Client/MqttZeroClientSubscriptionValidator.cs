namespace MqttZero.Client;

/// <summary>
/// 客户端订阅请求的统一校验。
/// </summary>
internal static class MqttZeroClientSubscriptionValidator
{
    /// <summary>
    /// 校验一条订阅请求。
    /// </summary>
    public static void Validate(MqttZeroClientSubscription subscription)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ArgumentNullException.ThrowIfNull(subscription.TopicFilter);
        if (subscription.NoLocal && subscription.TopicFilter.IsShared)
        {
            throw new ArgumentException(
                "A shared subscription cannot set NoLocal.",
                nameof(subscription));
        }
    }
}
