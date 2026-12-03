using MqttZero.Protocol;
using System.Buffers;
using System.Text;

namespace MqttZero.Server;

/// <summary>
/// 服务端公开入口的 MQTT UTF-8 校验。
/// </summary>
internal static class MqttZeroServerValidation
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    /// <summary>
    /// 把主题名称严格编码为 MQTT UTF-8。
    /// </summary>
    public static ReadOnlySequence<byte> EncodeTopic(
        string topic,
        string parameterName)
    {
        byte[] bytes = EncodeUtf8(topic, parameterName);
        ReadOnlySequence<byte> sequence = new(bytes);
        if (!MqttZeroProtocolValidator.IsValidTopicName(sequence))
        {
            throw new ArgumentException(
                "The MQTT topic name is invalid.",
                parameterName);
        }

        return sequence;
    }

    /// <summary>
    /// 校验服务端发布消息中的全部字符串字段。
    /// </summary>
    public static void ValidatePublishProperties(
        MqttPublishProperties properties,
        string parameterName)
    {
        ValidateUtf8(
            properties.ContentType,
            parameterName,
            allowEmpty: true);
        if (properties.ResponseTopic != null)
        {
            _ = EncodeTopic(properties.ResponseTopic, parameterName);
        }

        for (int index = 0; index < properties.UserProperties.Count; index++)
        {
            MqttUserProperty property = properties.UserProperties[index];
            ValidateUtf8(property.Name, parameterName, allowEmpty: true);
            ValidateUtf8(property.Value, parameterName, allowEmpty: true);
        }
    }

    /// <summary>
    /// 使用严格 UTF-8 编码并校验 MQTT 字符串约束。
    /// </summary>
    /// <param name="value">字符串。</param>
    /// <param name="parameterName">参数名。</param>
    /// <returns>编码后的字节。</returns>
    private static byte[] EncodeUtf8(
        string value,
        string parameterName)
    {
        try
        {
            byte[] bytes = StrictUtf8.GetBytes(value);
            if (bytes.Length > ushort.MaxValue ||
                !MqttZeroProtocolValidator.IsValidUtf8(
                    new ReadOnlySequence<byte>(bytes)))
            {
                throw new ArgumentException(
                    "The MQTT UTF-8 string is invalid.",
                    parameterName);
            }

            return bytes;
        }
        catch (EncoderFallbackException exception)
        {
            throw new ArgumentException(
                "The MQTT UTF-8 string is invalid.",
                parameterName,
                exception);
        }
    }

    /// <summary>
    /// 校验可选 MQTT UTF-8 字符串。
    /// </summary>
    /// <param name="value">字符串。</param>
    /// <param name="parameterName">参数名。</param>
    /// <param name="allowEmpty">是否允许空字符串。</param>
    private static void ValidateUtf8(
        string? value,
        string parameterName,
        bool allowEmpty)
    {
        if (value == null)
        {
            return;
        }

        if (!allowEmpty && value.Length == 0)
        {
            throw new ArgumentException(
                "The MQTT UTF-8 string must not be empty.",
                parameterName);
        }

        _ = EncodeUtf8(value, parameterName);
    }
}
