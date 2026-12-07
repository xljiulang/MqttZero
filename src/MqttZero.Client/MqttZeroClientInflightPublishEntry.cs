using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 一条未完成的出站发布。
/// </summary>
internal sealed class MqttZeroClientInflightPublishEntry
{
    private static readonly MqttZeroClientAcknowledgementWaiter EmptyWaiter = new();

    /// <summary>
    /// 获取报文标识符。
    /// </summary>
    public ushort PacketIdentifier { get; set; }

    /// <summary>
    /// 获取或设置当前握手阶段。
    /// </summary>
    public MqttZeroPublishAcknowledgementStage Stage { get; set; }

    /// <summary>
    /// 获取或设置当前等待的确认等待器。
    /// </summary>
    public MqttZeroClientAcknowledgementWaiter Waiter { get; set; } = EmptyWaiter;

    /// <summary>
    /// 获取或设置 QoS 2 PUBREL 阶段使用的等待器。
    /// </summary>
    public MqttZeroClientAcknowledgementWaiter? NextWaiter { get; set; }

    /// <summary>
    /// 清空字段以便对象池复用。
    /// </summary>
    public void Reset()
    {
        PacketIdentifier = 0;
        Stage = MqttZeroPublishAcknowledgementStage.AwaitPubAck;
        Waiter = EmptyWaiter;
        NextWaiter = null;
    }
}
