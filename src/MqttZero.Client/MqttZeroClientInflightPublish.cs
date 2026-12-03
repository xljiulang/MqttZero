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
    /// 获取原始发布消息，用于会话恢复后的重放。
    /// </summary>
    public required MqttZeroPublishMessage Message { get; init; }

    /// <summary>
    /// 获取或设置当前握手阶段。
    /// </summary>
    public required MqttZeroClientInflightStage Stage { get; set; }

    /// <summary>
    /// 获取或设置当前等待的确认等待器。
    /// </summary>
    public required MqttZeroClientAckWaiter Waiter { get; set; }

    /// <summary>
    /// 获取或设置当前持有该发布的连接，用于超时归属。
    /// </summary>
    public MqttZeroClientConnection? Owner { get; set; }
}
