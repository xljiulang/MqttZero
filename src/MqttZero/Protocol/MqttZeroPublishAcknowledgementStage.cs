namespace MqttZero.Protocol;

/// <summary>
/// QoS 1/2 发布的确认握手阶段。
/// </summary>
internal enum MqttZeroPublishAcknowledgementStage
{
    /// <summary>等待 PUBACK。</summary>
    AwaitPubAck = 0,

    /// <summary>等待 PUBREC。</summary>
    AwaitPubRec = 1,

    /// <summary>等待 PUBCOMP。</summary>
    AwaitPubComp = 2
}
