namespace MqttZero.Server.Clients;

/// <summary>
/// 决定 PUBLISH 写入模式；不区分 MQTT 3.1.1 与 5.0。
/// </summary>
internal static class MqttZeroPublishWritePolicy
{
    /// <summary>
    /// 单核 Broker 使用整包 Span 的负载阈值。
    /// </summary>
    internal const int SingleCoreSingleSpanMinPayloadLength = 64 * 1024;

    /// <summary>
    /// 多核 Broker 使用整包 Span 的负载阈值。
    /// </summary>
    internal const int MultiCoreSingleSpanMinPayloadLength = 16 * 1024;

    /// <summary>
    /// 解析一次 PUBLISH 的写入模式。
    /// </summary>
    /// <param name="isWebSocket">是否为 WebSocket 传输。</param>
    /// <param name="availableProcessorCount">Broker 可用核心数。</param>
    /// <param name="payloadLength">负载字节数。</param>
    /// <param name="propertiesIsEmpty">属性是否为空。</param>
    /// <returns>写入模式。</returns>
    internal static MqttZeroPublishWriteMode SelectMode(
        bool isWebSocket,
        int availableProcessorCount,
        int payloadLength,
        bool propertiesIsEmpty)
    {
        if (isWebSocket)
        {
            return MqttZeroPublishWriteMode.SingleSpan;
        }

        int threshold = availableProcessorCount >= 2
            ? MultiCoreSingleSpanMinPayloadLength
            : SingleCoreSingleSpanMinPayloadLength;
        if (payloadLength >= threshold)
        {
            return MqttZeroPublishWriteMode.SingleSpan;
        }

        if (propertiesIsEmpty)
        {
            return MqttZeroPublishWriteMode.HeaderThenPayload;
        }

        return MqttZeroPublishWriteMode.StreamingEncode;
    }

    /// <summary>
    /// 解析单条发布（不经过批次）的写入模式。
    /// </summary>
    /// <param name="isWebSocket">是否为 WebSocket 传输。</param>
    /// <returns>写入模式。</returns>
    internal static MqttZeroPublishWriteMode SelectSingleMode(
        bool isWebSocket)
    {
        return isWebSocket
            ? MqttZeroPublishWriteMode.SingleSpan
            : MqttZeroPublishWriteMode.StreamingEncode;
    }
}
