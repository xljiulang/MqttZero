namespace MqttZero.Client;

/// <summary>
/// 客户端操作失败时抛出的异常基类。
/// </summary>
public class MqttZeroClientException : Exception
{
    /// <summary>
    /// 初始化 <see cref="MqttZeroClientException"/> 的新实例。
    /// </summary>
    public MqttZeroClientException()
    {
    }

    /// <summary>
    /// 使用指定消息初始化 <see cref="MqttZeroClientException"/> 的新实例。
    /// </summary>
    /// <param name="message">异常消息。</param>
    public MqttZeroClientException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// 使用指定消息与内部异常初始化 <see cref="MqttZeroClientException"/> 的新实例。
    /// </summary>
    /// <param name="message">异常消息。</param>
    /// <param name="innerException">内部异常。</param>
    public MqttZeroClientException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
