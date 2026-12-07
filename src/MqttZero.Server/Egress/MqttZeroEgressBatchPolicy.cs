using MqttZero.Server.Clients;
using MqttZero.Protocol;
using System.Numerics;

namespace MqttZero.Server.Egress;

/// <summary>
/// 根据首条消息的编码长度调整单连接出站批次上限。
/// </summary>
internal static class MqttZeroEgressBatchPolicy
{
    private const int BatchShrinkThreshold = 32 * 1024;
    private const int ShrunkBatchBytes = 128 * 1024;
    private const int MaximumLargeMessageBatchBytes = 512 * 1024;
    private const int ShrunkBatchMessages = 2;

    /// <summary>
    /// 判断编码长度是否需要收紧批次。
    /// </summary>
    /// <param name="encodedLength">编码长度。</param>
    /// <returns>需要收紧时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    internal static bool ExceedsShrinkThreshold(int encodedLength)
    {
        return encodedLength >= BatchShrinkThreshold;
    }

    /// <summary>
    /// 解析本轮出站批次的字节数和消息数上限。
    /// </summary>
    /// <param name="encodedLength">首条消息的编码长度。</param>
    /// <param name="activeConnectionCount">当前活动连接数。</param>
    /// <param name="qualityOfServiceLevel">首条消息的服务质量等级。</param>
    /// <param name="configuredBytes">调用方配置的字节上限。</param>
    /// <param name="configuredMessages">调用方配置的消息数上限。</param>
    /// <returns>实际使用的字节数和消息数上限。</returns>
    internal static (int Bytes, int Messages) Resolve(
        int encodedLength,
        int activeConnectionCount,
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        int configuredBytes,
        int configuredMessages)
    {
        if (!ExceedsShrinkThreshold(encodedLength) ||
            MqttZeroPublishWritePolicy.IsLowFanout(activeConnectionCount))
        {
            return (configuredBytes, configuredMessages);
        }

        int twoMessageBytes = encodedLength > (int.MaxValue / 2)
            ? int.MaxValue
            : encodedLength * 2;
        int batchBytes = ShrunkBatchBytes;
        if (qualityOfServiceLevel == MqttQualityOfServiceLevel.AtMostOnce)
        {
            uint targetBytes = (uint)Math.Clamp(
                twoMessageBytes,
                ShrunkBatchBytes,
                MaximumLargeMessageBatchBytes);
            batchBytes =
                (int)BitOperations.RoundUpToPowerOf2(targetBytes);
        }

        return (
            Math.Min(configuredBytes, batchBytes),
            Math.Min(configuredMessages, ShrunkBatchMessages));
    }
}
