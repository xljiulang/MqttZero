
using MqttZero.Protocol;

namespace MqttZero.Client.Registration;

/// <summary>
/// 同类型 handler 的过滤器分组。
/// </summary>
internal sealed class MqttZeroClientTypedMessageHandlerGroup
{
    /// <summary>
    /// 获取 handler 类型。
    /// </summary>
    public required Type HandlerType { get; init; }

    /// <summary>
    /// 获取 handler 解析工厂。
    /// </summary>
    public required Func<IServiceProvider, IMqttZeroClientMessageHandler> Factory { get; init; }

    /// <summary>
    /// 获取该 handler 的过滤器列表。
    /// </summary>
    public List<MqttZeroTopicFilter> TopicFilters { get; } = [];
}
