
namespace MqttZero.Client.Registration;

/// <summary>
/// 单例 handler 实例注册。
/// </summary>
internal sealed class MqttZeroClientInstanceMessageHandlerRegistration
    : MqttZeroClientMessageHandlerRegistration
{
    /// <summary>
    /// 获取 handler 实例。
    /// </summary>
    public required IMqttZeroClientMessageHandler Handler { get; init; }
}
