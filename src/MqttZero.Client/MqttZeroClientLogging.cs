using Microsoft.Extensions.Logging;

namespace MqttZero.Client;

/// <summary>
/// 客户端日志事件。
/// </summary>
internal static partial class MqttZeroClientLogging
{
    /// <summary>
    /// 记录连接成功。
    /// </summary>
    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Information,
        Message = "MQTT client '{ClientName}' connected to {EndPoint}; session present: {SessionPresent}.")]
    public static partial void Connected(
        ILogger logger,
        string clientName,
        Uri endPoint,
        bool sessionPresent);

    /// <summary>
    /// 记录连接失败。
    /// </summary>
    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Warning,
        Message = "MQTT client '{ClientName}' connection attempt failed.")]
    public static partial void ConnectionFailed(
        ILogger logger,
        string clientName,
        Exception exception);

    /// <summary>
    /// 记录连接断开。
    /// </summary>
    [LoggerMessage(
        EventId = 3,
        Level = LogLevel.Warning,
        Message = "MQTT client '{ClientName}' disconnected: {Reason}.")]
    public static partial void Disconnected(
        ILogger logger,
        string clientName,
        string reason);

    /// <summary>
    /// 记录即将重连。
    /// </summary>
    [LoggerMessage(
        EventId = 4,
        Level = LogLevel.Information,
        Message = "MQTT client '{ClientName}' reconnecting in {Delay}.")]
    public static partial void Reconnecting(
        ILogger logger,
        string clientName,
        TimeSpan delay);

    /// <summary>
    /// 记录 handler 处理失败。
    /// </summary>
    [LoggerMessage(
        EventId = 5,
        Level = LogLevel.Error,
        Message = "MQTT client handler failed for topic '{Topic}'.")]
    public static partial void HandlerFailed(
        ILogger logger,
        string topic,
        Exception exception);
}
