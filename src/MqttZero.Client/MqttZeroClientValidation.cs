using System.Text;

namespace MqttZero.Client;

/// <summary>
/// 客户端出站 MQTT UTF-8 与 Topic 校验。
/// </summary>
internal static class MqttZeroClientValidation
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    /// <summary>
    /// 校验 MQTT UTF-8 字符串。
    /// </summary>
    public static void ValidateUtf8(
        string? value,
        string parameterName,
        bool allowEmpty = true)
    {
        if (value == null)
        {
            return;
        }

        if (!allowEmpty && value.Length == 0)
        {
            throw new ArgumentException(
                "The MQTT UTF-8 string cannot be empty.",
                parameterName);
        }

        if (value.Contains('\0', StringComparison.Ordinal))
        {
            throw new ArgumentException(
                "MQTT UTF-8 strings cannot contain NUL.",
                parameterName);
        }

        for (int index = 0; index < value.Length; index++)
        {
            if (char.IsSurrogate(value[index]) &&
                (index + 1 >= value.Length ||
                    !char.IsSurrogatePair(value[index], value[index + 1])))
            {
                throw new ArgumentException(
                    "MQTT UTF-8 strings must contain valid Unicode.",
                    parameterName);
            }

            if (char.IsHighSurrogate(value[index]))
            {
                index++;
            }
        }

        try
        {
            if (StrictUtf8.GetByteCount(value) > ushort.MaxValue)
            {
                throw new ArgumentException(
                    "MQTT UTF-8 strings cannot exceed 65535 bytes.",
                    parameterName);
            }
        }
        catch (EncoderFallbackException exception)
        {
            throw new ArgumentException(
                "MQTT UTF-8 strings must contain valid Unicode.",
                parameterName,
                exception);
        }
    }

    /// <summary>
    /// 校验 MQTT Topic Name。
    /// </summary>
    public static void ValidateTopicName(string? value, string parameterName)
    {
        ValidateUtf8(value, parameterName, allowEmpty: false);
        if (value != null &&
            value.AsSpan().IndexOfAny('+', '#') >= 0)
        {
            throw new ArgumentException(
                "MQTT topic names cannot contain wildcard characters.",
                parameterName);
        }
    }
}
