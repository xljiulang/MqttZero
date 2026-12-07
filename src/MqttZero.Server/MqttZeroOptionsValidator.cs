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
        MqttZeroOptionValidation.Positive(
            options.MaxActiveConnections,
            nameof(options.MaxActiveConnections));
        MqttZeroOptionValidation.Positive(
            options.MaxSessions,
            nameof(options.MaxSessions));
        MqttZeroOptionValidation.NonNegative(
            options.EventLoopShardCount,
            nameof(options.EventLoopShardCount));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(
            options.EventLoopShardCount,
            256,
            nameof(options.EventLoopShardCount));

        MqttZeroOptionValidation.Positive(
            options.MaxSubscriptionsPerSession,
            nameof(options.MaxSubscriptionsPerSession));
        MqttZeroOptionValidation.Positive(
            options.MaxInflight,
            nameof(options.MaxInflight));
        MqttZeroOptionValidation.Positive(
            options.OutboundBatchBytes,
            nameof(options.OutboundBatchBytes));
        MqttZeroOptionValidation.Positive(
            options.OutboundBatchMessages,
            nameof(options.OutboundBatchMessages));
        MqttZeroOptionValidation.Positive(
            options.OutboundBatchDuration,
            nameof(options.OutboundBatchDuration));

        MqttZeroOptionValidation.Positive(
            options.MaxAwaitingPubRel,
            nameof(options.MaxAwaitingPubRel));
        MqttZeroOptionValidation.Positive(
            options.MaxMessageQueueLength,
            nameof(options.MaxMessageQueueLength));
        MqttZeroOptionValidation.Positive(
            options.MaximumPacketSize,
            nameof(options.MaximumPacketSize));
        MqttZeroOptionValidation.NonNegative(
            options.MaxRetainedMessages,
            nameof(options.MaxRetainedMessages));
        MqttZeroOptionValidation.Positive(
            options.MaxRetainedBytes,
            nameof(options.MaxRetainedBytes));

        MqttZeroOptionValidation.Positive(
            options.ConnectTimeout,
            nameof(options.ConnectTimeout));
        MqttZeroOptionValidation.Positive(
            options.IncompletePacketTimeout,
            nameof(options.IncompletePacketTimeout));
        MqttZeroOptionValidation.Positive(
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
    /// 抛出指向配置属性的范围异常。
    /// </summary>
    /// <param name="parameterName">配置属性名称。</param>
    /// <param name="actualValue">实际值。</param>
    /// <param name="message">异常消息。</param>
    [DoesNotReturn]
    private static void ThrowOutOfRange(
        string parameterName,
        object actualValue,
        string message)
    {
        throw new ArgumentOutOfRangeException(
            parameterName,
            actualValue,
            message);
    }

}
