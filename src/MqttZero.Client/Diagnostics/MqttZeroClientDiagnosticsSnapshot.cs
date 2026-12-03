namespace MqttZero.Client.Diagnostics;

/// <summary>
/// 客户端诊断快照。
/// </summary>
/// <param name="State">当前连接状态。</param>
/// <param name="PublishesSent">已写出的发布数。</param>
/// <param name="PublishesReceived">已收到的发布数。</param>
/// <param name="PublishesAcknowledged">已完成确认的发布数。</param>
/// <param name="Reconnects">已发起的重连次数。</param>
/// <param name="InflightPublishes">当前未完成的发布数。</param>
/// <param name="LastError">最近一次错误消息。</param>
public readonly record struct MqttZeroClientDiagnosticsSnapshot(
    MqttZeroClientState State,
    long PublishesSent,
    long PublishesReceived,
    long PublishesAcknowledged,
    long Reconnects,
    int InflightPublishes,
    string? LastError);
