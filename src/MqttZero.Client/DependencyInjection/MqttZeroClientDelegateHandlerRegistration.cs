using MqttZero.Client.Handlers;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 委托 handler 注册。
/// </summary>
internal sealed class MqttZeroClientDelegateHandlerRegistration
    : MqttZeroClientHandlerRegistration
{
    /// <summary>
    /// 获取委托 handler。
    /// </summary>
    public required Func<MqttZeroClientMessageContext, CancellationToken, ValueTask> Handler { get; init; }
}
