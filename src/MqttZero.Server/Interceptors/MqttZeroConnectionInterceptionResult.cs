namespace MqttZero.Server.Interceptors;

/// <summary>
/// CONNECT 处理的拦截结果。
/// </summary>
public enum MqttZeroConnectionInterceptionResult
{
    /// <summary>继续处理。</summary>
    Continue,
    /// <summary>用 CONNACK 原因码拒绝，并发送 CONNACK 后关闭连接。</summary>
    Reject,
    /// <summary>不发送 CONNACK，直接关闭连接。</summary>
    Drop
}
