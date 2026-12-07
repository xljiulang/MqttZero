namespace MqttZero.Protocol;

/// <summary>
/// 客户端与服务端共享的 PUBLISH 握手阶段规则。
/// </summary>
internal static class MqttZeroPublishHandshake
{
    /// <summary>
    /// 获取一条发布写出后应等待的确认阶段。
    /// </summary>
    /// <param name="qualityOfServiceLevel">服务质量等级。</param>
    /// <returns>QoS 2 为等待 PUBREC，其余为等待 PUBACK。</returns>
    public static MqttZeroPublishAcknowledgementStage InitialStage(
        MqttQualityOfServiceLevel qualityOfServiceLevel)
    {
        return qualityOfServiceLevel == MqttQualityOfServiceLevel.ExactlyOnce
            ? MqttZeroPublishAcknowledgementStage.AwaitPubRec
            : MqttZeroPublishAcknowledgementStage.AwaitPubAck;
    }
}
