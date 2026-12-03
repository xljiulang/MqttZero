namespace MqttZero.Client;

/// <summary>
/// 一条未完成的出站发布。
/// </summary>
internal sealed class MqttZeroClientInflightPublish
{
    /// <summary>
    /// 获取报文标识符。
    /// </summary>
    public required ushort PacketIdentifier { get; init; }

    /// <summary>
    /// 获取或设置当前握手阶段。
    /// </summary>
    public required MqttZeroClientInflightStage Stage { get; set; }

    /// <summary>
    /// 获取或设置当前等待的确认等待器。
    /// </summary>
    public required MqttZeroClientAckWaiter Waiter { get; set; }

    /// <summary>
    /// 获取或设置 QoS 2 PUBREL 阶段使用的等待器。
    /// </summary>
    public MqttZeroClientAckWaiter? NextWaiter { get; set; }
}
