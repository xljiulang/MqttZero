using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Client;

/// <summary>
/// 客户端配置的启动期校验。
/// </summary>
internal static class MqttZeroClientOptionsValidator
{
    /// <summary>
    /// 校验客户端配置。
    /// </summary>
    public static void Validate(MqttZeroClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.EndPoint == null ||
            !options.EndPoint.IsAbsoluteUri ||
            string.IsNullOrEmpty(options.EndPoint.Host))
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.EndPoint must be an absolute URI with a host.",
                nameof(options));
        }

        if (options.ProtocolVersion is not (
            MqttProtocolVersion.V311 or MqttProtocolVersion.V500))
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.ProtocolVersion must be MQTT 3.1.1 or 5.0.",
                nameof(options));
        }

        if (string.IsNullOrEmpty(options.ClientId) && !options.CleanStart)
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.ClientId must be non-empty when CleanStart is false.",
                nameof(options));
        }

        if (options.ClientId != null &&
            (!MqttZeroProtocolValidator.TryGetUtf8ByteCount(
                options.ClientId,
                out int clientIdByteCount) ||
                clientIdByteCount > ushort.MaxValue))
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.ClientId must be valid UTF-8 and cannot exceed 65535 bytes.",
                nameof(options));
        }

        if (options.KeepAlive < TimeSpan.Zero ||
            options.KeepAlive > TimeSpan.FromSeconds(ushort.MaxValue))
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.KeepAlive must be between zero and 65535 seconds.");
        }

        ValidatePositive(options.ConnectTimeout, nameof(options.ConnectTimeout));
        ValidatePositive(options.ResponseTimeout, nameof(options.ResponseTimeout));
        if (options.ReceiveMaximum == 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.ReceiveMaximum must be positive.");
        }

        if (options.MaximumPacketSize == 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.MaximumPacketSize must be positive.");
        }

        if (options.MaxInflightPublishes <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.MaxInflightPublishes must be positive.");
        }

        if (options.SessionExpiryInterval.HasValue &&
            (options.SessionExpiryInterval.Value < TimeSpan.Zero ||
                options.SessionExpiryInterval.Value.TotalSeconds > uint.MaxValue))
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.SessionExpiryInterval must fit in an unsigned 32-bit seconds value.");
        }

        if (options.Will != null)
        {
            ValidateWill(options);
        }

        MqttZeroProtocolValidator.ValidateUtf8String(
            options.UserName,
            nameof(options.UserName));
    }

    /// <summary>
    /// 校验时间间隔为正。
    /// </summary>
    private static void ValidatePositive(TimeSpan value, string parameterName)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                parameterName,
                $"{parameterName} must be positive.");
        }
    }

    /// <summary>
    /// 校验遗嘱配置。
    /// </summary>
    private static void ValidateWill(MqttZeroClientOptions options)
    {
        MqttZeroClientWillOptions? will = options.Will;
        if (will == null)
        {
            return;
        }

        if (!MqttZeroProtocolValidator.IsValidTopicName(will.Topic))
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.Will.Topic must be a valid MQTT topic name.",
                nameof(options));
        }

        MqttZeroProtocolValidator.ValidateUtf8String(
            will.ContentType,
            nameof(will.ContentType));
        MqttZeroProtocolValidator.ValidateTopicName(
            will.ResponseTopic,
            nameof(will.ResponseTopic));

        if (will.PayloadFormatIndicator == MqttPayloadFormatIndicator.Utf8 &&
            !MqttZeroProtocolValidator.IsValidUtf8(
                new ReadOnlySequence<byte>(will.Payload)))
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.Will.Payload must be valid UTF-8.",
                nameof(options));
        }

        if (options.ProtocolVersion == MqttProtocolVersion.V311 &&
            (will.DelayInterval.HasValue ||
                will.PayloadFormatIndicator.HasValue ||
                will.MessageExpiryInterval.HasValue ||
                will.ContentType != null ||
                will.ResponseTopic != null ||
                will.CorrelationData.HasValue ||
                will.UserProperties.Count > 0))
        {
            throw new NotSupportedException(
                "MQTT 3.1.1 wills cannot carry MQTT 5 properties.");
        }
    }

}
