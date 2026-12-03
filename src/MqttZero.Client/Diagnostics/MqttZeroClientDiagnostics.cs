using System.Diagnostics.Metrics;

namespace MqttZero.Client.Diagnostics;

/// <summary>
/// 客户端计数器与指标。
/// </summary>
internal sealed class MqttZeroClientDiagnostics
{
    private static readonly Meter Meter = new("MqttZero.Client", "1.0.0");
    private static readonly Counter<long> PublishesSent = Meter.CreateCounter<long>("mqttzero.client.publishes.sent");
    private static readonly Counter<long> PublishesReceived = Meter.CreateCounter<long>("mqttzero.client.publishes.received");
    private static readonly Counter<long> Reconnects = Meter.CreateCounter<long>("mqttzero.client.reconnects");
    private static readonly Histogram<double> PublishAckDuration = Meter.CreateHistogram<double>("mqttzero.client.publish.duration", "ms");

    private long _publishesSent;
    private long _publishesReceived;
    private long _publishesAcknowledged;
    private long _reconnects;
    private string? _lastError;

    /// <summary>
    /// 记录一次发布写出。
    /// </summary>
    public void OnPublishSent()
    {
        Interlocked.Increment(ref _publishesSent);
        PublishesSent.Add(1);
    }

    /// <summary>
    /// 记录一次入站发布。
    /// </summary>
    public void OnPublishReceived()
    {
        Interlocked.Increment(ref _publishesReceived);
        PublishesReceived.Add(1);
    }

    /// <summary>
    /// 记录一次发布确认耗时。
    /// </summary>
    public void OnPublishAcknowledged(double milliseconds)
    {
        Interlocked.Increment(ref _publishesAcknowledged);
        PublishAckDuration.Record(milliseconds);
    }

    /// <summary>
    /// 记录一次重连。
    /// </summary>
    public void OnReconnect()
    {
        Interlocked.Increment(ref _reconnects);
        Reconnects.Add(1);
    }

    /// <summary>
    /// 记录最近一次错误。
    /// </summary>
    public void OnError(string message)
    {
        _lastError = message;
    }

    /// <summary>
    /// 创建诊断快照。
    /// </summary>
    public MqttZeroClientDiagnosticsSnapshot Snapshot(
        MqttZeroClientState state,
        int inflightPublishes)
    {
        return new MqttZeroClientDiagnosticsSnapshot(
            state,
            Interlocked.Read(ref _publishesSent),
            Interlocked.Read(ref _publishesReceived),
            Interlocked.Read(ref _publishesAcknowledged),
            Interlocked.Read(ref _reconnects),
            inflightPublishes,
            _lastError);
    }
}
