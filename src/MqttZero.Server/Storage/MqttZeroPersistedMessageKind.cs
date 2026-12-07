namespace MqttZero.Server.Storage;

/// <summary>
/// 持久化消息的类别。
/// </summary>
public enum MqttZeroPersistedMessageKind
{
    /// <summary>已入队等待后续投递的出站消息。</summary>
    OutboundQueued,
    /// <summary>出站 QoS 1/2 在途。</summary>
    OutboundInflight,
    /// <summary>入站 QoS 2 等待 PUBREL。</summary>
    InboundQos2AwaitingPubRel,

    /// <summary>已受理的入站 QoS 1，等待后台路由。</summary>
    InboundQos1AwaitingDispatch
}
