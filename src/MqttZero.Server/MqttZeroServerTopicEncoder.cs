using MqttZero.Protocol;
using System.Buffers;
using System.Text;

namespace MqttZero.Server;

/// <summary>
/// 服务端公开入口的 MQTT Topic 编码。
/// </summary>
internal static class MqttZeroServerTopicEncoder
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

}
