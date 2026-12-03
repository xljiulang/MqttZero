using MqttZero.Protocol;
using System.Buffers;
using System.Text;

namespace MqttZero.Client;

/// <summary>
/// 客户端配置的启动期校验。
/// </summary>
internal static class MqttZeroClientOptionsValidator
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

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
            (!TryGetUtf8Bytes(options.ClientId, out byte[]? clientIdBytes) ||
                clientIdBytes.AsSpan().IndexOf((byte)0) >= 0 ||
                clientIdBytes.Length > ushort.MaxValue))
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

        MqttZeroClientValidation.ValidateUtf8(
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

        if (!TryGetUtf8Bytes(will.Topic, out byte[]? topicBytes) ||
            !MqttZeroProtocolValidator.IsValidTopicName(
                new ReadOnlySequence<byte>(topicBytes)))
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.Will.Topic must be a valid MQTT topic name.",
                nameof(options));
        }

        MqttZeroClientValidation.ValidateUtf8(
            will.ContentType,
            nameof(will.ContentType));
        MqttZeroClientValidation.ValidateTopicName(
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

    /// <summary>
    /// 把字符串编码为 UTF-8 序列。
    /// </summary>
    private static bool TryGetUtf8Bytes(
        string value,
        out byte[] bytes)
    {
        try
        {
            bytes = StrictUtf8.GetBytes(value);
            return true;
        }
        catch (EncoderFallbackException)
        {
            bytes = [];
            return false;
        }
    }
}
