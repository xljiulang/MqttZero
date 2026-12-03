
namespace MqttZero.Client.Registration;

/// <summary>
/// 委托 handler 注册。
/// </summary>
internal sealed class MqttZeroClientDelegateMessageHandlerRegistration
    : MqttZeroClientMessageHandlerRegistration
{
    /// <summary>
    /// 获取委托 handler。
    /// </summary>
    public required Func<MqttZeroClientMessageContext, CancellationToken, ValueTask> Handler { get; init; }
}
