namespace MqttZero.Server.Scheduling;

/// <summary>
/// 首个出站顺序异常。
/// </summary>
internal sealed record MqttZeroOrderingAnomaly(
    string Owner,
    MqttZeroOrderingBoundary Boundary,
    long PreviousOrdinal,
    long CurrentOrdinal);
