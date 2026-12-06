using System.Buffers;
using System.Diagnostics;

namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// Tracks delivery integrity and delivery latency for one subscriber.
/// </summary>
internal sealed class BenchmarkDeliveryTracker
{
    private MqttZeroLatencyHistogram? _latency;
    private long _maxSequence;
    private long _maxPublishTimestamp;
    private long _receivedMessages;
    private long _sequenceRegressions;
    private long _duplicateSequenceMessages;
    private long _unsequencedMessages;
    private Action? _onDelivered;
    private readonly bool _verifyPayloadPattern;
    private readonly object _anomalyGate = new();
    private readonly List<BenchmarkSequenceAnomaly> _anomalies = [];

    public BenchmarkDeliveryTracker(
        MqttZeroLatencyHistogram? latency = null,
        bool verifyPayloadPattern = false)
    {
        _latency = latency;
        _verifyPayloadPattern = verifyPayloadPattern;
    }

    public void AttachLatency(MqttZeroLatencyHistogram? latency)
    {
        Volatile.Write(ref _latency, latency);
    }

    /// <summary>
    /// 获取或设置每条投递到达后触发的回调，用于唤醒被字节预算暂停的发布者。
    /// </summary>
    public Action? OnDelivered
    {
        get
        {
            return Volatile.Read(ref _onDelivered);
        }

        set
        {
            Volatile.Write(ref _onDelivered, value);
        }
    }

    public long ReceivedMessages
    {
        get
        {
            return Interlocked.Read(ref _receivedMessages);
        }
    }

    public long MaxSequence
    {
        get
        {
            return Interlocked.Read(ref _maxSequence);
        }
    }

    public long SequenceRegressions
    {
        get
        {
            return Interlocked.Read(ref _sequenceRegressions);
        }
    }

    public long DuplicateSequenceMessages
    {
        get
        {
            return Interlocked.Read(ref _duplicateSequenceMessages);
        }
    }

    public long UnsequencedMessages
    {
        get
        {
            return Interlocked.Read(ref _unsequencedMessages);
        }
    }

    public int SubscriberIndex { get; set; } = -1;

    public IReadOnlyList<BenchmarkSequenceAnomaly> SequenceAnomalies
    {
        get
        {
            lock (_anomalyGate)
            {
                return _anomalies.ToArray();
            }
        }
    }

    public void OnMessageReceived(ReadOnlySequence<byte> payload)
    {
        Interlocked.Increment(ref _receivedMessages);
        Volatile.Read(ref _onDelivered)?.Invoke();
        Span<byte> header = stackalloc byte[BenchmarkDeliveryEnvelope.HeaderLength];
        if (payload.Length < BenchmarkDeliveryEnvelope.HeaderLength)
        {
            Interlocked.Increment(ref _unsequencedMessages);
            return;
        }

        payload.Slice(0, BenchmarkDeliveryEnvelope.HeaderLength)
            .CopyTo(header);
        if (!BenchmarkDeliveryEnvelope.TryRead(
                header,
                out long sequence,
                out long publishTimestamp))
        {
            Interlocked.Increment(ref _unsequencedMessages);
            return;
        }

        while (true)
        {
            long current = Volatile.Read(ref _maxSequence);
            if (sequence <= current)
            {
                bool? payloadPatternValid = _verifyPayloadPattern
                    ? BenchmarkDeliveryEnvelope.ValidatePattern(
                        payload,
                        sequence)
                    : null;
                if (sequence == current)
                {
                    Interlocked.Increment(
                        ref _duplicateSequenceMessages);
                }
                else
                {
                    Interlocked.Increment(ref _sequenceRegressions);
                }

                RecordAnomaly(
                    current,
                    sequence,
                    Volatile.Read(ref _maxPublishTimestamp),
                    publishTimestamp,
                    payloadPatternValid);
                break;
            }

            if (Interlocked.CompareExchange(
                ref _maxSequence,
                sequence,
                current) == current)
            {
                Volatile.Write(
                    ref _maxPublishTimestamp,
                    publishTimestamp);
                break;
            }
        }

        MqttZeroLatencyHistogram? latency = Volatile.Read(ref _latency);
        if (latency != null)
        {
            long now = Stopwatch.GetTimestamp();
            if (publishTimestamp > 0 &&
                now > publishTimestamp)
            {
                latency.RecordTicks(now - publishTimestamp);
            }
        }
    }

    private void RecordAnomaly(
        long previousMaxSequence,
        long receivedSequence,
        long previousMaxPublishTimestamp,
        long receivedPublishTimestamp,
        bool? payloadPatternValid)
    {
        lock (_anomalyGate)
        {
            if (_anomalies.Count >= 8)
            {
                return;
            }

            BenchmarkSequenceAnomaly anomaly = new(
                SubscriberIndex,
                previousMaxSequence,
                receivedSequence,
                previousMaxSequence - receivedSequence,
                previousMaxPublishTimestamp,
                receivedPublishTimestamp,
                payloadPatternValid,
                receivedSequence == previousMaxSequence);
            _anomalies.Add(anomaly);
            Console.Error.WriteLine(
                FormattableString.Invariant(
                    $"SEQUENCE_DIAG subscriber={anomaly.SubscriberIndex} previous={anomaly.PreviousMaxSequence} current={anomaly.ReceivedSequence} shortfall={anomaly.Shortfall} duplicate={anomaly.IsDuplicate} pattern-valid={anomaly.PayloadPatternValid?.ToString() ?? "unknown"}"));
        }
    }
}
