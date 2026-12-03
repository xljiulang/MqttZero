using MqttZero.Client.Handlers;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 同类型 handler 的过滤器分组。
/// </summary>
internal sealed class MqttZeroClientTypedHandlerGroup
{
    /// <summary>
    /// 获取 handler 类型。
    /// </summary>
    public required Type HandlerType { get; init; }

    /// <summary>
    /// 获取 handler 解析工厂。
    /// </summary>
    public required Func<IServiceProvider, IMqttZeroClientHandler> Factory { get; init; }

    /// <summary>
    /// 获取该 handler 的过滤器列表。
    /// </summary>
    public List<string> TopicFilters { get; } = [];
}
