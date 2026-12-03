using MqttZero.Client.Handlers;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 单例 handler 实例注册。
/// </summary>
internal sealed class MqttZeroClientInstanceHandlerRegistration
    : MqttZeroClientHandlerRegistration
{
    /// <summary>
    /// 获取 handler 实例。
    /// </summary>
    public required IMqttZeroClientHandler Handler { get; init; }
}
