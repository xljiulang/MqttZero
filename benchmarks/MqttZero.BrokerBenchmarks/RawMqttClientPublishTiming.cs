using System.Diagnostics;

namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 记录 QoS 2 发布调用内部的分段耗时：进入调用、拿到写锁、写完报文、收到 PUBREC。
/// </summary>
internal sealed class RawMqttClientPublishTiming : IDisposable
{
    private readonly MqttZeroLatencyHistogram _lockWait = new();
    private readonly MqttZeroLatencyHistogram _write = new();
    private readonly MqttZeroLatencyHistogram _ackWait = new();
    private readonly MqttZeroLatencyHistogram _total = new();
    private long _entered;
    private long _locked;
    private long _written;

    public void RecordEnter()
    {
        Volatile.Write(ref _entered, Stopwatch.GetTimestamp());
    }

    public void RecordLocked()
    {
        long now = Stopwatch.GetTimestamp();
        Volatile.Write(ref _locked, now);
        _lockWait.RecordTicks(now - Volatile.Read(ref _entered));
    }

    public void RecordWritten()
    {
        long now = Stopwatch.GetTimestamp();
        Volatile.Write(ref _written, now);
        _write.RecordTicks(now - Volatile.Read(ref _locked));
    }

    public void RecordAck()
    {
        long now = Stopwatch.GetTimestamp();
        _ackWait.RecordTicks(now - Volatile.Read(ref _written));
        _total.RecordTicks(now - Volatile.Read(ref _entered));
    }

    public RawMqttClientPublishTimingSnapshot? GetSnapshot()
    {
        if (_total.Count == 0)
        {
            return null;
        }

        return new RawMqttClientPublishTimingSnapshot(
            _total.Count,
            _lockWait.GetPercentileMicroseconds(0.50),
            _lockWait.GetPercentileMicroseconds(0.95),
            _lockWait.GetPercentileMicroseconds(0.99),
            _write.GetPercentileMicroseconds(0.50),
            _write.GetPercentileMicroseconds(0.95),
            _write.GetPercentileMicroseconds(0.99),
            _ackWait.GetPercentileMicroseconds(0.50),
            _ackWait.GetPercentileMicroseconds(0.95),
            _ackWait.GetPercentileMicroseconds(0.99),
            _total.GetPercentileMicroseconds(0.50),
            _total.GetPercentileMicroseconds(0.95),
            _total.GetPercentileMicroseconds(0.99));
    }

    public void Dispose()
    {
        _lockWait.Dispose();
        _write.Dispose();
        _ackWait.Dispose();
        _total.Dispose();
    }
}
