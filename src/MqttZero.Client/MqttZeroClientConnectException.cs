using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 连接被 Broker 拒绝或连接阶段失败时抛出的异常。
/// </summary>
public sealed class MqttZeroClientConnectException : MqttZeroClientException
{
    /// <summary>
    /// 初始化 <see cref="MqttZeroClientConnectException"/> 的新实例。
    /// </summary>
    /// <param name="message">异常消息。</param>
    public MqttZeroClientConnectException(string message)
        : base(message)
    {
    }

    /// <summary>
    /// 初始化 <see cref="MqttZeroClientConnectException"/> 的新实例。
    /// </summary>
    /// <param name="message">异常消息。</param>
    /// <param name="innerException">底层连接异常。</param>
    public MqttZeroClientConnectException(
        string message,
        Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>
    /// 初始化 <see cref="MqttZeroClientConnectException"/> 的新实例。
    /// </summary>
    /// <param name="message">异常消息。</param>
    /// <param name="reasonCode">CONNACK 原因码。</param>
    /// <param name="reasonString">CONNACK 原因字符串。</param>
    public MqttZeroClientConnectException(
        string message,
        MqttReasonCode reasonCode,
        string? reasonString)
        : base(message)
    {
        ReasonCode = reasonCode;
        ReasonString = reasonString;
    }

    /// <summary>
    /// 获取 CONNACK 原因码。
    /// </summary>
    public MqttReasonCode ReasonCode { get; }

    /// <summary>
    /// 获取 CONNACK 原因字符串。
    /// </summary>
    public string? ReasonString { get; }
}
