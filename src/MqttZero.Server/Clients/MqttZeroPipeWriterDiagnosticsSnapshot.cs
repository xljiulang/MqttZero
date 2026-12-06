namespace MqttZero.Server.Clients;

/// <summary>
/// 单连接目标写入器诊断快照。
/// </summary>
internal sealed record MqttZeroPipeWriterDiagnosticsSnapshot(
    long GetSpanCount,
    long GetMemoryCount,
    long ZeroHintCount,
    long MaximumRequestedBytes,
    long MaximumReturnedBytes,
    long AdvanceCount,
    long AdvancedBytes,
    long WriteAsyncCount,
    long MaximumWriteAsyncBytes,
    long FlushCount,
    long FlushTicks);
