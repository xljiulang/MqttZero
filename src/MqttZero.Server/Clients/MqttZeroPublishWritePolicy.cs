using MqttZero.Protocol;

namespace MqttZero.Server.Clients;

/// <summary>
/// 决定 PUBLISH 写入模式；不区分 MQTT 3.1.1 与 5.0。
/// </summary>
internal static class MqttZeroPublishWritePolicy
{
    /// <summary>
    /// 低扇出的最大活动连接数。
    /// </summary>
    internal const int LowFanoutMaxConnections = 2;

    /// <summary>
    /// 单条消息使用整包 Span 的负载阈值。
    /// </summary>
    internal const int LargePayloadThreshold = 64 * 1024;

    /// <summary>
    /// 判断活动连接数是否属于低扇出。
    /// </summary>
    /// <param name="activeConnectionCount">当前活动连接数。</param>
    /// <returns>低扇出时为 <see langword="true"/>。</returns>
    internal static bool IsLowFanout(int activeConnectionCount)
    {
        return activeConnectionCount is > 0 and <= LowFanoutMaxConnections;
    }

    /// <summary>
    /// 解析一次 PUBLISH 的写入模式。
    /// </summary>
    /// <param name="isWebSocket">是否为 WebSocket 传输。</param>
    /// <param name="activeConnectionCount">当前活动连接数。</param>
    /// <param name="qualityOfServiceLevel">服务质量等级。</param>
    /// <param name="messageCount">本批消息数量。</param>
    /// <param name="payloadLength">负载字节数。</param>
    /// <param name="propertiesIsEmpty">属性是否为空。</param>
    /// <returns>写入模式。</returns>
    internal static MqttZeroPublishWriteMode Resolve(
        bool isWebSocket,
        int activeConnectionCount,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        int messageCount,
        int payloadLength,
        bool propertiesIsEmpty)
    {
        if (isWebSocket || IsLowFanout(activeConnectionCount))
        {
            return MqttZeroPublishWriteMode.SingleSpan;
        }

        if (payloadLength >= LargePayloadThreshold &&
            activeConnectionCount > LowFanoutMaxConnections &&
            (messageCount == 1 ||
                qualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce))
        {
            return MqttZeroPublishWriteMode.SingleSpan;
        }

        if (payloadLength < LargePayloadThreshold &&
            propertiesIsEmpty)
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
    internal static MqttZeroPublishWriteMode ResolveSingle(
        bool isWebSocket)
    {
        return isWebSocket
            ? MqttZeroPublishWriteMode.SingleSpan
            : MqttZeroPublishWriteMode.StreamingEncode;
    }
}
