using MqttZero.Protocol;
using System.Buffers;
using System.Text;

namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 将完整 MQTT PUBLISH 目标长度换算为 Payload 长度。
/// </summary>
internal static class BenchmarkPacketSizing
{
    private static readonly byte[] Topic =
        Encoding.UTF8.GetBytes("bench/topic");

    /// <summary>
    /// 计算使 MQTT PUBLISH 编码长度精确等于目标值的 Payload 长度。
    /// </summary>
    /// <param name="targetPacketSize">目标 MQTT PUBLISH 完整编码长度。</param>
    /// <param name="qos">QoS；仅支持 0、1、2。</param>
    /// <param name="version">MQTT 协议版本。</param>
    /// <returns>对应的 Payload 长度。</returns>
    internal static int ResolvePayloadSize(
        int targetPacketSize,
        int qos,
        MqttProtocolVersion version)
    {
        int headerLength = GetEncodedLength(0, qos, version);
        int payloadSize = targetPacketSize - headerLength;
        for (int attempt = 0; attempt < 3; attempt++)
        {
            if (payloadSize <= 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(targetPacketSize),
                    targetPacketSize,
                    "The target packet size must be larger than the MQTT header.");
            }

            int actualPacketSize = GetEncodedLength(
                payloadSize,
                qos,
                version);
            int difference = targetPacketSize - actualPacketSize;
            if (difference == 0)
            {
                return payloadSize;
            }

            payloadSize += difference;
        }

        throw new InvalidOperationException(
            "The resolved payload does not produce the requested packet size.");
    }

    /// <summary>
    /// 计算指定 Payload 大小对应的 MQTT PUBLISH 完整编码长度。
    /// </summary>
    /// <param name="payloadSize">Payload 长度。</param>
    /// <param name="qos">QoS；仅支持 0、1、2。</param>
    /// <param name="version">MQTT 协议版本。</param>
    /// <returns>完整 PUBLISH 编码长度。</returns>
    internal static int GetEncodedLength(
        int payloadSize,
        int qos,
        MqttProtocolVersion version)
    {
        MqttQualityOfServiceLevel qualityOfServiceLevel = qos switch
        {
            0 => MqttQualityOfServiceLevel.AtMostOnce,
            1 => MqttQualityOfServiceLevel.AtLeastOnce,
            2 => MqttQualityOfServiceLevel.ExactlyOnce,
            _ => throw new ArgumentOutOfRangeException(
                nameof(qos),
                qos,
                "The benchmark packet sizing supports QoS 0, 1 and 2.")
        };
        MqttZeroPublishView view = new(
            new ReadOnlySequence<byte>(Topic),
            ReadOnlySequence<byte>.Empty,
            new ReadOnlySequence<byte>(new byte[payloadSize]),
            qualityOfServiceLevel,
            qualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce
                ? (ushort)0
                : (ushort)1,
            duplicate: false,
            retain: false,
            messageExpiryInterval: null,
            subscriptionIdentifier: null,
            topicAlias: null);
        return MqttPublishPacketCodec.GetEncodedLength(view, version);
    }
}
