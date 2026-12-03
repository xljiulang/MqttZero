using MqttZero.Protocol;
using System.Buffers;
using System.Text;

namespace MqttZero.Server;

/// <summary>
/// 服务端公开入口的 MQTT UTF-8 校验。
/// </summary>
internal static class MqttZeroServerValidation
{
    /// <summary>
    /// 把主题名称严格编码为 MQTT UTF-8。
    /// </summary>
    public static ReadOnlySequence<byte> EncodeTopic(
        string topic,
        string parameterName)
    {
        ValidateTopic(topic, parameterName);

        return new ReadOnlySequence<byte>(
            Encoding.UTF8.GetBytes(topic));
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
            ValidateTopic(properties.ResponseTopic, parameterName);
        }

        for (int index = 0; index < properties.UserProperties.Count; index++)
        {
            MqttUserProperty property = properties.UserProperties[index];
            ValidateUtf8(property.Name, parameterName, allowEmpty: true);
            ValidateUtf8(property.Value, parameterName, allowEmpty: true);
        }
    }

    /// <summary>
    /// 校验主题名称且不创建临时 UTF-8 字符串。
    /// </summary>
    /// <param name="value">主题名称。</param>
    /// <param name="parameterName">参数名。</param>
    private static void ValidateTopic(
        string value,
        string parameterName)
    {
        MqttZeroProtocolValidator.ValidateTopicName(
            value,
            parameterName);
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
        MqttZeroProtocolValidator.ValidateUtf8String(
            value,
            parameterName,
            allowEmpty);
    }
}
