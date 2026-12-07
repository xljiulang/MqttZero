using MqttZero.Protocol;

namespace MqttZero.Client.Registration;

/// <summary>
/// 线程安全的客户端期望订阅与成功订阅注册表。
/// </summary>
internal sealed class MqttZeroClientSubscriptionRegistry
{
    private readonly object _gate = new();
    private readonly Dictionary<MqttZeroTopicFilter, MqttZeroClientSubscriptionOptions> _desired = [];
    private readonly HashSet<MqttZeroTopicFilter> _active = [];

    /// <summary>
    /// 初始化订阅注册表。
    /// </summary>
    /// <param name="handlers">初始 handler 注册。</param>
    public MqttZeroClientSubscriptionRegistry(
        IReadOnlyList<MqttZeroClientMessageHandlerRegistration> handlers)
    {
        foreach (MqttZeroClientMessageHandlerRegistration registration in handlers)
        {
            _desired.TryAdd(
                registration.Subscription.TopicFilter,
                registration.Subscription);
        }
    }

    /// <summary>
    /// 获取期望订阅快照。
    /// </summary>
    public MqttZeroClientSubscriptionOptions[] SnapshotDesired()
    {
        lock (_gate)
        {
            return [.. _desired.Values];
        }
    }

    /// <summary>
    /// 清空当前连接已成功建立的订阅。
    /// </summary>
    public void ClearActive()
    {
        lock (_gate)
        {
            _active.Clear();
        }
    }

    /// <summary>
    /// 获取当前连接已成功建立的订阅快照。
    /// </summary>
    public MqttZeroTopicFilter[] SnapshotActive()
    {
        lock (_gate)
        {
            return [.. _active];
        }
    }

    /// <summary>
    /// 应用一次订阅结果。
    /// </summary>
    public void ApplySubscribeResults(
        IReadOnlyList<MqttZeroClientSubscriptionOptions> subscriptions,
        IReadOnlyList<MqttZeroSubscriptionResult> reasons)
    {
        lock (_gate)
        {
            Dictionary<MqttZeroTopicFilter, MqttZeroClientSubscriptionOptions> byFilter = [];
            foreach (MqttZeroClientSubscriptionOptions subscription in subscriptions)
            {
                byFilter[subscription.TopicFilter] = subscription;
            }
            foreach (MqttZeroSubscriptionResult reason in reasons)
            {
                if (!reason.Succeeded ||
                    !byFilter.TryGetValue(reason.TopicFilter, out MqttZeroClientSubscriptionOptions? subscription))
                {
                    continue;
                }

                _desired[reason.TopicFilter] = subscription;
                _active.Add(reason.TopicFilter);
            }
        }
    }

    /// <summary>
    /// 应用一次退订结果。
    /// </summary>
    public void ApplyUnsubscribeResults(
        IReadOnlyList<MqttZeroUnsubscriptionResult> results)
    {
        lock (_gate)
        {
            foreach (MqttZeroUnsubscriptionResult result in results)
            {
                if (!result.Succeeded)
                {
                    continue;
                }

                _desired.Remove(result.TopicFilter);
                _active.Remove(result.TopicFilter);
            }
        }
    }
}
