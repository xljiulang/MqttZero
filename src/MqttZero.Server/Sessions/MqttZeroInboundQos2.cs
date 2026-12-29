using MqttZero.Server.Memory;

namespace MqttZero.Server.Sessions;

/// <summary>
/// 入站 QoS 2 发布在等待 PUBREL 期间的会话状态。
/// </summary>
internal readonly struct MqttZeroInboundQos2
{
    /// <summary>
    /// 初始化 MqttZeroInboundQos2 的新实例。
    /// </summary>
    /// <param name="lease">消息租约。</param>
    /// <param name="routed">是否已经完成首次路由。</param>
    public MqttZeroInboundQos2(
        MqttZeroMessageLease lease,
        bool routed = false)
    {
        Lease = lease ?? throw new ArgumentNullException(nameof(lease));
        Routed = routed;
    }

    /// <summary>
    /// 消息租约。
    /// </summary>
    public MqttZeroMessageLease Lease { get; }

    /// <summary>
    /// 是否已经完成首次路由。
    /// </summary>
    public bool Routed { get; }

    /// <summary>
    /// 返回已完成首次路由的状态。
    /// </summary>
    /// <returns>带有已路由标记的状态。</returns>
    public MqttZeroInboundQos2 MarkRouted()
    {
        return Routed ? this : new MqttZeroInboundQos2(Lease, routed: true);
    }
}
