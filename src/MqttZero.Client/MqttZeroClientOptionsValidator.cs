using MqttZero.Protocol;
using System.Buffers;
using System.Text;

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

        if (options.ClientId == null && !options.CleanStart)
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.ClientId is required when CleanStart is false.",
                nameof(options));
        }

        if (options.ClientId != null &&
            Encoding.UTF8.GetByteCount(options.ClientId) > ushort.MaxValue)
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.ClientId cannot exceed 65535 bytes.",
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
            options.SessionExpiryInterval.Value < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.SessionExpiryInterval cannot be negative.");
        }

        ValidatePositive(options.Reconnect.InitialDelay, nameof(options.Reconnect.InitialDelay));
        if (options.Reconnect.MaxDelay < options.Reconnect.InitialDelay)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.Reconnect.MaxDelay cannot be smaller than InitialDelay.");
        }

        if (options.Reconnect.Multiplier < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "MqttZeroClientOptions.Reconnect.Multiplier must be at least one.");
        }

        if (options.Will != null)
        {
            ValidateWill(options);
        }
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

        if (!MqttZeroProtocolValidator.IsValidTopicName(ToSequence(will.Topic)))
        {
            throw new ArgumentException(
                "MqttZeroClientOptions.Will.Topic must be a valid MQTT topic name.",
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
    private static ReadOnlySequence<byte> ToSequence(string value)
    {
        return new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(value));
    }
}
