namespace MqttZero.Client;

/// <summary>
/// 发布的 QoS 握手阶段。
/// </summary>
internal enum MqttZeroClientInflightStage
{
    /// <summary>等待 PUBACK。</summary>
    AwaitPubAck = 0,

    /// <summary>等待 PUBREC。</summary>
    AwaitPubRec = 1,

    /// <summary>等待 PUBCOMP。</summary>
    AwaitPubComp = 2
}
