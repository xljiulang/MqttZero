namespace MqttZero.Server;

/// <summary>
/// 入站缓冲区解析后的下一步动作。
/// </summary>
internal enum MqttZeroInboundReadAction
{
    NotHandled,
    Handled,
    StopReading
}
