using MqttZero.Client.Handlers;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 由 DI 解析的类 handler 注册。
/// </summary>
internal sealed class MqttZeroClientTypedHandlerRegistration
    : MqttZeroClientHandlerRegistration
{
    /// <summary>
    /// 获取 handler 类型。
    /// </summary>
    public required Type HandlerType { get; init; }

    /// <summary>
    /// 获取按连接名解析 handler 的工厂。
    /// </summary>
    public required Func<IServiceProvider, string, IMqttZeroClientHandler> Factory { get; init; }
}
