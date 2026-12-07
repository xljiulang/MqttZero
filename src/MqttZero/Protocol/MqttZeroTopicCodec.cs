using System.Text;

namespace MqttZero.Protocol;

/// <summary>
/// MQTT Topic 的 UTF-8 编码助手。
/// </summary>
internal static class MqttZeroTopicCodec
{
    /// <summary>
    /// 校验主题并计算 UTF-8 字节数。
    /// </summary>
    /// <param name="topic">主题名称。</param>
    /// <param name="parameterName">参数名。</param>
    /// <returns>UTF-8 字节数。</returns>
    public static int GetByteCount(
        string topic,
        string parameterName)
    {
        MqttZeroProtocolValidator.ValidateTopicName(
            topic,
            parameterName);
        return Encoding.UTF8.GetByteCount(topic);
    }

    /// <summary>
    /// 计算已校验主题的 UTF-8 字节数。
    /// </summary>
    /// <param name="topic">已校验的主题名称。</param>
    /// <returns>UTF-8 字节数。</returns>
    public static int GetByteCount(string topic)
    {
        return Encoding.UTF8.GetByteCount(topic);
    }

    /// <summary>
    /// 把已校验主题写入目标缓冲区。
    /// </summary>
    /// <param name="topic">主题名称。</param>
    /// <param name="destination">目标缓冲区。</param>
    /// <returns>写入的字节数。</returns>
    public static int Encode(
        string topic,
        Span<byte> destination)
    {
        return Encoding.UTF8.GetBytes(topic, destination);
    }
}
