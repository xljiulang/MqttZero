namespace MqttZero.Client;

/// <summary>
/// 连接中断导致未完成的 QoS 1/2 发布无法确认时抛出的异常。
/// </summary>
public sealed class MqttZeroClientSessionLostException : MqttZeroClientException
{
    /// <summary>
    /// 初始化 <see cref="MqttZeroClientSessionLostException"/> 的新实例。
    /// </summary>
    /// <param name="message">异常消息。</param>
    public MqttZeroClientSessionLostException(string message)
        : base(message)
    {
    }
}
