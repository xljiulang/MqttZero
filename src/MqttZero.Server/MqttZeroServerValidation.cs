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
        MqttZeroProtocolValidator.ValidateTopicName(
            topic,
            parameterName);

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
        MqttZeroProtocolValidator.ValidateUtf8String(
            properties.ContentType,
            parameterName,
            allowEmpty: true);
        if (properties.ResponseTopic != null)
        {
            MqttZeroProtocolValidator.ValidateTopicName(
                properties.ResponseTopic,
                parameterName);
        }

        for (int index = 0; index < properties.UserProperties.Count; index++)
        {
            MqttUserProperty property = properties.UserProperties[index];
            MqttZeroProtocolValidator.ValidateUtf8String(
                property.Name,
                parameterName,
                allowEmpty: true);
            MqttZeroProtocolValidator.ValidateUtf8String(
                property.Value,
                parameterName,
                allowEmpty: true);
        }
    }
}
