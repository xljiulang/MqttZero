using MqttZero.Protocol;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Server;

/// <summary>
/// 配置项的启动期校验。
/// </summary>
internal static class MqttZeroOptionsValidator
{
    /// <summary>
    /// 校验 Broker 启动前必须满足的整数、时长和字符串约束。
    /// </summary>
    /// <param name="options">选项。</param>
    public static void Validate(MqttZeroOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ValidatePositive(
            options.MaxActiveConnections,
            nameof(options.MaxActiveConnections));
        ValidatePositive(options.MaxSessions, nameof(options.MaxSessions));
        ArgumentOutOfRangeException.ThrowIfNegative(
            options.EventLoopShardCount,
            nameof(options.EventLoopShardCount));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(
            options.EventLoopShardCount,
            256,
            nameof(options.EventLoopShardCount));

        ValidatePositive(
            options.MaxSubscriptionsPerSession,
            nameof(options.MaxSubscriptionsPerSession));
        ValidatePositive(options.MaxInflight, nameof(options.MaxInflight));
        ValidatePositive(
            options.OutboundBatchBytes,
            nameof(options.OutboundBatchBytes));
        ValidatePositive(
            options.OutboundBatchMessages,
            nameof(options.OutboundBatchMessages));
        ValidatePositive(
            options.OutboundBatchDuration,
            nameof(options.OutboundBatchDuration));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            options.MaxBufferedBytes,
            nameof(options.MaxBufferedBytes));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(
            options.OutboundBatchBytes,
            options.MaxBufferedBytes,
            nameof(options.OutboundBatchBytes));

        ValidatePositive(options.MaxAwaitingPubRel, nameof(options.MaxAwaitingPubRel));
        ValidatePositive(
            options.MaxMessageQueueLength,
            nameof(options.MaxMessageQueueLength));
        ValidatePositive(options.MaxPacketSize, nameof(options.MaxPacketSize));
        ArgumentOutOfRangeException.ThrowIfNegative(
            options.MaxRetainedMessages,
            nameof(options.MaxRetainedMessages));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            options.MaxRetainedBytes,
            nameof(options.MaxRetainedBytes));

        ValidatePositive(options.ConnectTimeout, nameof(options.ConnectTimeout));
        ValidatePositive(
            options.IncompletePacketTimeout,
            nameof(options.IncompletePacketTimeout));
        ValidatePositive(
            options.KeepAliveCheckInterval,
            nameof(options.KeepAliveCheckInterval));
        if (options.MaxSessionExpiryInterval.HasValue &&
            options.MaxSessionExpiryInterval.Value < TimeSpan.Zero)
        {
            ThrowOutOfRange(
                nameof(options.MaxSessionExpiryInterval),
                options.MaxSessionExpiryInterval.Value,
                "MqttZeroOptions.MaxSessionExpiryInterval cannot be negative.");
        }

        MqttZeroProtocolValidator.ValidateUtf8String(
            options.ResponseInformation,
            nameof(MqttZeroOptions.ResponseInformation));
    }

    /// <summary>
    /// 校验整数配置为正数。
    /// </summary>
    /// <param name="value">值。</param>
    /// <param name="propertyName">属性名称。</param>
    private static void ValidatePositive(int value, string propertyName)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            value,
            propertyName);
    }

    /// <summary>
    /// 校验时长配置为正数。
    /// </summary>
    /// <param name="value">值。</param>
    /// <param name="propertyName">属性名称。</param>
    private static void ValidatePositive(TimeSpan value, string propertyName)
    {
        if (value <= TimeSpan.Zero)
        {
            ThrowOutOfRange(
                propertyName,
                value,
                $"MqttZeroOptions.{propertyName} must be positive.");
        }
    }

    /// <summary>
    /// 抛出指向配置属性的范围异常。
    /// </summary>
    /// <param name="propertyName">配置属性名称。</param>
    /// <param name="actualValue">实际值。</param>
    /// <param name="message">异常消息。</param>
    [DoesNotReturn]
    private static void ThrowOutOfRange(
        string propertyName,
        object actualValue,
        string message)
    {
        throw new ArgumentOutOfRangeException(
            propertyName,
            actualValue,
            message);
    }
}
