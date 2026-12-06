namespace MqttZero.Server.Scheduling;

/// <summary>
/// 出站消息顺序诊断边界。
/// </summary>
internal enum MqttZeroOrderingBoundary
{
    FanoutEnqueue = 0,
    SessionEnqueue = 1,
    EgressDequeue = 2,
    WriteGate = 3,
    PipeAdvance = 4
}
