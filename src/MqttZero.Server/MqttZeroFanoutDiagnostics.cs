using MqttZero.Protocol;

namespace MqttZero.Server;

/// <summary>
/// 扇出与出站路径的诊断计数。
/// </summary>
internal sealed class MqttZeroFanoutDiagnostics : IDisposable
{
    private readonly bool _enabled;
    private readonly MqttZeroMicrosecondHistogram? _egressAsynchronousFlushHistogram;
    private readonly MqttZeroMicrosecondHistogram? _egressBatchMessagesHistogram;
    private readonly MqttZeroMicrosecondHistogram? _egressLargeMessageFlushEwmaHistogram;
    private readonly MqttZeroMicrosecondHistogram? _egressOutputHistogram;
    private readonly MqttZeroMicrosecondHistogram? _egressReadyHistogram;
    private readonly MqttZeroMicrosecondHistogram? _egressSynchronousFlushHistogram;
    private readonly MqttZeroMicrosecondHistogram? _pendingArrivalGapHistogram;
    private readonly MqttZeroMicrosecondHistogram? _pendingDepthAtEnqueueHistogram;
    private readonly MqttZeroMicrosecondHistogram? _pendingDepthAtSignalHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos2InboundPublishToPubRecHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos2OutboundPublishToPubRecHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos2PubRecToPubCompHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos2InflightToPubCompHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos2InflightDepthHistogram;
    private readonly MqttZeroMicrosecondHistogram? _ackShardWaitPubRecHistogram;
    private readonly MqttZeroMicrosecondHistogram? _ackShardWaitPubRelHistogram;
    private readonly MqttZeroMicrosecondHistogram? _ackShardWaitPubCompHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos1PublishToInboundQueuedHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos1PublishDecodeHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos1DecodedToInboundQueuedHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos1InboundQueuedToPubAckSubmittedHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos1PublishToPubAckSubmittedHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos1PubAckQueueWaitHistogram;
    private readonly MqttZeroMicrosecondHistogram? _qos1PubAckWriteHistogram;
    private readonly MqttZeroMicrosecondHistogram? _transportAcceptedToFirstPublishDecodeHistogram;
    private long _acknowledgementBatchCount;
    private long _acknowledgementViewCount;
    private long _deliveryCount;
    private long _egressDrainCount;
    private long _egressEmptyDataDrainCount;
    private long _egressReadyToExecuteCount;
    private long _egressSignalCount;
    private long _egressSignalWithoutPendingCount;
    private long _egressSynchronousFlushCount;
    private long _encodedPublishCount;
    private long _flushWaitCount;
    private long _localBatchCount;
    private int _maxPendingQueueDepth;
    private long _maxFanoutTicks;
    private long _publishCount;
    private long _remoteBatchCount;
    private long _scheduledActorCount;
    private long _scheduledActorPassCount;
    private long _schedulerPassCount;
    private long _totalEgressDrainTicks;
    private long _maxEgressDrainTicks;
    private long _egressDataBatchCount;
    private long _egressBatchMessageCount;
    private long _egressBatchByteCount;
    private long _egressFlushStartCount;
    private long _egressLargeMessageBatchDecisionCount;
    private long _egressLargeMessageDowngradeCount;
    private long _egressLargeMessageTarget2Count;
    private long _egressLargeMessageTarget4Count;
    private long _egressLargeMessageUpgradeCount;
    private long _maxInflightUpdateTicks;
    private long _maxPendingSelectionTicks;
    private long _maxPublishEncodeTicks;
    private long _maxPublishWriteTicks;
    private long _maxEgressReadyToExecuteTicks;
    private long _fanoutSchedulerBatchCount;
    private long _fanoutSchedulerEnqueueCount;
    private long _fanoutSchedulerFailureCount;
    private long _fanoutFailureCount;
    private long _fanoutSchedulerPassCount;
    private long _maxFanoutSchedulerWaitTicks;
    private long _totalFanoutTicks;
    private long _totalEgressSchedulerTicks;
    private long _totalInflightUpdateTicks;
    private long _totalPendingSelectionTicks;
    private long _totalPublishEncodeTicks;
    private long _totalPublishWriteTicks;
    private long _totalEgressReadyToExecuteTicks;
    private long _shardOwnershipViolationCount;
    private long _ackWorkCount;
    private long _controlBatchCount;
    private long _controlBatchFrameMax;
    private long _controlBatchFrameSum;
    private long _controlFrameCount;
    private long _controlFrameDirectCount;
    private long _controlFrameQueuedCount;
    private long _maxAckWorkQueueTicks;
    private int _maxAcknowledgementBatchSize;
    private long _maxAcknowledgementCoreTicks;
    private long _maxControlWriteTicks;
    private long _qosZeroDeferredCount;
    private long _qosZeroDirectCount;
    private long _totalAckWorkQueueTicks;
    private long _totalAcknowledgementCoreTicks;
    private long _totalControlWriteTicks;
    private int _currentEgressFlushPendingCount;
    private long _currentEncodedBytesAwaitingFlush;
    private int _maxEgressFlushPendingCount;
    private long _maxEncodedBytesAwaitingFlush;
    private int _maxInflightQueueDepth;
    private long _messageStoreFastPathCount;
    private long _egressAsynchronousFlushCount;
    private long _maxEgressAsynchronousFlushTicks;
    private long _maxEgressOutputTicks;
    private long _maxEgressSynchronousFlushTicks;
    private long _pendingArrivalGapCount;
    private long _pendingDepthAtEnqueueCount;
    private long _pendingDepthAtSignalCount;
    private long _egressOutputCount;
    private long _totalEgressAsynchronousFlushTicks;
    private long _totalEgressOutputTicks;
    private long _totalEgressSynchronousFlushTicks;
    private long _qos2InboundPublishCount;
    private long _qos2PubRecReceiveCount;
    private long _ackShardWaitPubRecCount;
    private long _ackShardWaitPubRelCount;
    private long _ackShardWaitPubCompCount;
    private long _qos1PublishAckCount;
    private long _qos1PubAckDirectCount;
    private long _qos1PubAckReservedCount;
    private long _qos1PubAckQueuedCount;
    private long _qos1PubAckFallbackCount;
    private long _qos1PubAckFailureCount;
    private long _qos1PubAckQueueWaitCount;
    private long _qos1PubAckWriteCount;
    private long _transportAcceptedToFirstPublishDecodeCount;

    /// <summary>
    /// 初始化 MqttZeroFanoutDiagnostics 的新实例。
    /// </summary>
    public MqttZeroFanoutDiagnostics()
        : this(AppContext.TryGetSwitch(
            MqttZeroBrokerDiagnostics.FanoutAppContextSwitchName,
            out bool enabled) && enabled)
    {
    }

    /// <summary>
    /// 初始化 MqttZeroFanoutDiagnostics 的新实例。
    /// </summary>
    /// <param name="enabled">对应的 enabled。</param>
    internal MqttZeroFanoutDiagnostics(bool enabled)
    {
        _enabled = enabled;
        if (enabled)
        {
            _egressReadyHistogram = new MqttZeroMicrosecondHistogram();
            _egressBatchMessagesHistogram = new MqttZeroMicrosecondHistogram();
            _egressLargeMessageFlushEwmaHistogram =
                new MqttZeroMicrosecondHistogram();
            _egressSynchronousFlushHistogram =
                new MqttZeroMicrosecondHistogram();
            _egressAsynchronousFlushHistogram =
                new MqttZeroMicrosecondHistogram();
            _egressOutputHistogram = new MqttZeroMicrosecondHistogram();
            _pendingArrivalGapHistogram = new MqttZeroMicrosecondHistogram();
            _pendingDepthAtEnqueueHistogram =
                new MqttZeroMicrosecondHistogram();
            _pendingDepthAtSignalHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos2InboundPublishToPubRecHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos2OutboundPublishToPubRecHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos2PubRecToPubCompHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos2InflightToPubCompHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos2InflightDepthHistogram =
                new MqttZeroMicrosecondHistogram();
            _ackShardWaitPubRecHistogram =
                new MqttZeroMicrosecondHistogram();
            _ackShardWaitPubRelHistogram =
                new MqttZeroMicrosecondHistogram();
            _ackShardWaitPubCompHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos1PublishToInboundQueuedHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos1PublishDecodeHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos1DecodedToInboundQueuedHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos1InboundQueuedToPubAckSubmittedHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos1PublishToPubAckSubmittedHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos1PubAckQueueWaitHistogram =
                new MqttZeroMicrosecondHistogram();
            _qos1PubAckWriteHistogram =
                new MqttZeroMicrosecondHistogram();
            _transportAcceptedToFirstPublishDecodeHistogram =
                new MqttZeroMicrosecondHistogram();
        }
    }

    /// <summary>
    /// Enabled 的值。
    /// </summary>
    public bool Enabled
    {
        get
        {
            return _enabled;
        }
    }

    /// <summary>
    /// 获取快照。
    /// </summary>
    /// <returns>对应的结果。</returns>
    public MqttZeroFanoutDiagnosticsSnapshot GetSnapshot()
    {
        double egressReadyP50Microseconds =
            _egressReadyHistogram?.GetPercentileMicroseconds(0.50) ?? 0;
        double egressReadyP95Microseconds =
            _egressReadyHistogram?.GetPercentileMicroseconds(0.95) ?? 0;
        double egressReadyP99Microseconds =
            _egressReadyHistogram?.GetPercentileMicroseconds(0.99) ?? 0;
        long egressBatchP50Messages =
            _egressBatchMessagesHistogram?.GetPercentileValue(0.50) ?? 0;
        long egressBatchP95Messages =
            _egressBatchMessagesHistogram?.GetPercentileValue(0.95) ?? 0;
        long egressBatchP99Messages =
            _egressBatchMessagesHistogram?.GetPercentileValue(0.99) ?? 0;
        double egressSynchronousFlushP50Microseconds =
            _egressSynchronousFlushHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double egressSynchronousFlushP95Microseconds =
            _egressSynchronousFlushHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double egressSynchronousFlushP99Microseconds =
            _egressSynchronousFlushHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double egressAsynchronousFlushP50Microseconds =
            _egressAsynchronousFlushHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double egressAsynchronousFlushP95Microseconds =
            _egressAsynchronousFlushHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double egressAsynchronousFlushP99Microseconds =
            _egressAsynchronousFlushHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double egressOutputP50Microseconds =
            _egressOutputHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double egressOutputP95Microseconds =
            _egressOutputHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double egressOutputP99Microseconds =
            _egressOutputHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double pendingArrivalGapP50Microseconds =
            _pendingArrivalGapHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double pendingArrivalGapP95Microseconds =
            _pendingArrivalGapHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double pendingArrivalGapP99Microseconds =
            _pendingArrivalGapHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        long pendingDepthAtEnqueueP50 =
            _pendingDepthAtEnqueueHistogram?
                .GetPercentileValue(0.50) ?? 0;
        long pendingDepthAtEnqueueP95 =
            _pendingDepthAtEnqueueHistogram?
                .GetPercentileValue(0.95) ?? 0;
        long pendingDepthAtEnqueueP99 =
            _pendingDepthAtEnqueueHistogram?
                .GetPercentileValue(0.99) ?? 0;
        long pendingDepthAtSignalP50 =
            _pendingDepthAtSignalHistogram?
                .GetPercentileValue(0.50) ?? 0;
        long pendingDepthAtSignalP95 =
            _pendingDepthAtSignalHistogram?
                .GetPercentileValue(0.95) ?? 0;
        long pendingDepthAtSignalP99 =
            _pendingDepthAtSignalHistogram?
                .GetPercentileValue(0.99) ?? 0;
        double qos2InboundPublishToPubRecP50Microseconds =
            _qos2InboundPublishToPubRecHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos2InboundPublishToPubRecP95Microseconds =
            _qos2InboundPublishToPubRecHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos2InboundPublishToPubRecP99Microseconds =
            _qos2InboundPublishToPubRecHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos2OutboundPublishToPubRecP50Microseconds =
            _qos2OutboundPublishToPubRecHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos2OutboundPublishToPubRecP95Microseconds =
            _qos2OutboundPublishToPubRecHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos2OutboundPublishToPubRecP99Microseconds =
            _qos2OutboundPublishToPubRecHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos2PubRecToPubCompP50Microseconds =
            _qos2PubRecToPubCompHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos2PubRecToPubCompP95Microseconds =
            _qos2PubRecToPubCompHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos2PubRecToPubCompP99Microseconds =
            _qos2PubRecToPubCompHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos2InflightToPubCompP50Microseconds =
            _qos2InflightToPubCompHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos2InflightToPubCompP95Microseconds =
            _qos2InflightToPubCompHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos2InflightToPubCompP99Microseconds =
            _qos2InflightToPubCompHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        long qos2InflightDepthP50 =
            _qos2InflightDepthHistogram?
                .GetPercentileValue(0.50) ?? 0;
        long qos2InflightDepthP95 =
            _qos2InflightDepthHistogram?
                .GetPercentileValue(0.95) ?? 0;
        long qos2InflightDepthP99 =
            _qos2InflightDepthHistogram?
                .GetPercentileValue(0.99) ?? 0;
        double ackShardWaitPubRecP50Microseconds =
            _ackShardWaitPubRecHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double ackShardWaitPubRecP95Microseconds =
            _ackShardWaitPubRecHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double ackShardWaitPubRecP99Microseconds =
            _ackShardWaitPubRecHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double ackShardWaitPubRelP50Microseconds =
            _ackShardWaitPubRelHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double ackShardWaitPubRelP95Microseconds =
            _ackShardWaitPubRelHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double ackShardWaitPubRelP99Microseconds =
            _ackShardWaitPubRelHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double ackShardWaitPubCompP50Microseconds =
            _ackShardWaitPubCompHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double ackShardWaitPubCompP95Microseconds =
            _ackShardWaitPubCompHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double ackShardWaitPubCompP99Microseconds =
            _ackShardWaitPubCompHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos1PublishToInboundQueuedP50Microseconds =
            _qos1PublishToInboundQueuedHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos1PublishToInboundQueuedP95Microseconds =
            _qos1PublishToInboundQueuedHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos1PublishToInboundQueuedP99Microseconds =
            _qos1PublishToInboundQueuedHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos1PublishDecodeP50Microseconds =
            _qos1PublishDecodeHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos1PublishDecodeP95Microseconds =
            _qos1PublishDecodeHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos1PublishDecodeP99Microseconds =
            _qos1PublishDecodeHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos1DecodedToInboundQueuedP50Microseconds =
            _qos1DecodedToInboundQueuedHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos1DecodedToInboundQueuedP95Microseconds =
            _qos1DecodedToInboundQueuedHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos1DecodedToInboundQueuedP99Microseconds =
            _qos1DecodedToInboundQueuedHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos1InboundQueuedToPubAckSubmittedP50Microseconds =
            _qos1InboundQueuedToPubAckSubmittedHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos1InboundQueuedToPubAckSubmittedP95Microseconds =
            _qos1InboundQueuedToPubAckSubmittedHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos1InboundQueuedToPubAckSubmittedP99Microseconds =
            _qos1InboundQueuedToPubAckSubmittedHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos1PublishToPubAckSubmittedP50Microseconds =
            _qos1PublishToPubAckSubmittedHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos1PublishToPubAckSubmittedP95Microseconds =
            _qos1PublishToPubAckSubmittedHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos1PublishToPubAckSubmittedP99Microseconds =
            _qos1PublishToPubAckSubmittedHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos1PubAckQueueWaitP50Microseconds =
            _qos1PubAckQueueWaitHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos1PubAckQueueWaitP95Microseconds =
            _qos1PubAckQueueWaitHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos1PubAckQueueWaitP99Microseconds =
            _qos1PubAckQueueWaitHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double qos1PubAckWriteP50Microseconds =
            _qos1PubAckWriteHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double qos1PubAckWriteP95Microseconds =
            _qos1PubAckWriteHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double qos1PubAckWriteP99Microseconds =
            _qos1PubAckWriteHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double transportAcceptedToFirstPublishDecodeP50Microseconds =
            _transportAcceptedToFirstPublishDecodeHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double transportAcceptedToFirstPublishDecodeP95Microseconds =
            _transportAcceptedToFirstPublishDecodeHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double transportAcceptedToFirstPublishDecodeP99Microseconds =
            _transportAcceptedToFirstPublishDecodeHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        double egressLargeMessageFlushEwmaP50Microseconds =
            _egressLargeMessageFlushEwmaHistogram?
                .GetPercentileMicroseconds(0.50) ?? 0;
        double egressLargeMessageFlushEwmaP95Microseconds =
            _egressLargeMessageFlushEwmaHistogram?
                .GetPercentileMicroseconds(0.95) ?? 0;
        double egressLargeMessageFlushEwmaP99Microseconds =
            _egressLargeMessageFlushEwmaHistogram?
                .GetPercentileMicroseconds(0.99) ?? 0;
        return new MqttZeroFanoutDiagnosticsSnapshot(
            Interlocked.Read(ref _publishCount),
            Interlocked.Read(ref _localBatchCount),
            Interlocked.Read(ref _remoteBatchCount),
            Interlocked.Read(ref _deliveryCount),
            Interlocked.Read(ref _totalFanoutTicks),
            Interlocked.Read(ref _maxFanoutTicks),
            Interlocked.Read(ref _egressSignalCount),
            Interlocked.Read(ref _egressDrainCount),
            Interlocked.Read(ref _egressEmptyDataDrainCount),
            Interlocked.Read(ref _egressReadyToExecuteCount),
            Interlocked.Read(ref _totalEgressReadyToExecuteTicks),
            Interlocked.Read(ref _maxEgressReadyToExecuteTicks),
            egressReadyP50Microseconds,
            egressReadyP95Microseconds,
            egressReadyP99Microseconds,
            Interlocked.Read(ref _egressSynchronousFlushCount),
            Interlocked.Read(ref _egressSignalWithoutPendingCount),
            Interlocked.Read(ref _encodedPublishCount),
            Interlocked.Read(ref _flushWaitCount),
            Volatile.Read(ref _maxPendingQueueDepth),
            Interlocked.Read(ref _scheduledActorCount),
            Interlocked.Read(ref _schedulerPassCount),
            Interlocked.Read(ref _scheduledActorPassCount),
            Interlocked.Read(ref _totalEgressSchedulerTicks),
            Interlocked.Read(ref _totalEgressDrainTicks),
            Interlocked.Read(ref _maxEgressDrainTicks),
            Interlocked.Read(ref _egressDataBatchCount),
            Interlocked.Read(ref _egressBatchMessageCount),
            Interlocked.Read(ref _egressBatchByteCount),
            egressBatchP50Messages,
            egressBatchP95Messages,
            egressBatchP99Messages,
            Interlocked.Read(ref _egressFlushStartCount),
            Interlocked.Read(ref _fanoutSchedulerEnqueueCount),
            Interlocked.Read(ref _fanoutSchedulerPassCount),
            Interlocked.Read(ref _fanoutSchedulerBatchCount),
            Interlocked.Read(ref _fanoutSchedulerFailureCount),
            Interlocked.Read(ref _maxFanoutSchedulerWaitTicks) *
                1_000_000d /
                System.Diagnostics.Stopwatch.Frequency,
            Interlocked.Read(ref _totalPendingSelectionTicks),
            Interlocked.Read(ref _maxPendingSelectionTicks),
            Interlocked.Read(ref _totalInflightUpdateTicks),
            Interlocked.Read(ref _maxInflightUpdateTicks),
            Interlocked.Read(ref _totalPublishEncodeTicks),
            Interlocked.Read(ref _maxPublishEncodeTicks),
            Interlocked.Read(ref _totalPublishWriteTicks),
            Interlocked.Read(ref _maxPublishWriteTicks),
            Interlocked.Read(ref _fanoutFailureCount),
            Interlocked.Read(ref _shardOwnershipViolationCount),
            Interlocked.Read(ref _controlFrameCount),
            Interlocked.Read(ref _controlFrameDirectCount),
            Interlocked.Read(ref _controlFrameQueuedCount),
            Interlocked.Read(ref _controlBatchCount),
            Interlocked.Read(ref _controlBatchFrameSum),
            Interlocked.Read(ref _controlBatchFrameMax),
            Interlocked.Read(ref _totalControlWriteTicks),
            Interlocked.Read(ref _maxControlWriteTicks),
            Interlocked.Read(ref _ackWorkCount),
            Interlocked.Read(ref _totalAckWorkQueueTicks),
            Interlocked.Read(ref _maxAckWorkQueueTicks),
            Interlocked.Read(ref _qosZeroDirectCount),
            Interlocked.Read(ref _qosZeroDeferredCount),
            Interlocked.Read(ref _acknowledgementBatchCount),
            Interlocked.Read(ref _acknowledgementViewCount),
            Volatile.Read(ref _maxAcknowledgementBatchSize),
            Interlocked.Read(ref _totalAcknowledgementCoreTicks),
            Interlocked.Read(ref _maxAcknowledgementCoreTicks),
            Interlocked.Read(ref _messageStoreFastPathCount),
            Volatile.Read(ref _currentEgressFlushPendingCount),
            Interlocked.Read(ref _currentEncodedBytesAwaitingFlush),
            Volatile.Read(ref _maxEgressFlushPendingCount),
            Interlocked.Read(ref _maxEncodedBytesAwaitingFlush),
            Volatile.Read(ref _maxPendingQueueDepth),
            Volatile.Read(ref _maxInflightQueueDepth),
            Interlocked.Read(ref _egressAsynchronousFlushCount),
            Interlocked.Read(ref _totalEgressSynchronousFlushTicks),
            Interlocked.Read(ref _maxEgressSynchronousFlushTicks),
            egressSynchronousFlushP50Microseconds,
            egressSynchronousFlushP95Microseconds,
            egressSynchronousFlushP99Microseconds,
            Interlocked.Read(ref _totalEgressAsynchronousFlushTicks),
            Interlocked.Read(ref _maxEgressAsynchronousFlushTicks),
            egressAsynchronousFlushP50Microseconds,
            egressAsynchronousFlushP95Microseconds,
            egressAsynchronousFlushP99Microseconds,
            Interlocked.Read(ref _totalEgressOutputTicks),
            Interlocked.Read(ref _maxEgressOutputTicks),
            Interlocked.Read(ref _egressOutputCount),
            egressOutputP50Microseconds,
            egressOutputP95Microseconds,
            egressOutputP99Microseconds,
            Interlocked.Read(ref _pendingArrivalGapCount),
            pendingArrivalGapP50Microseconds,
            pendingArrivalGapP95Microseconds,
            pendingArrivalGapP99Microseconds,
            Interlocked.Read(ref _pendingDepthAtEnqueueCount),
            pendingDepthAtEnqueueP50,
            pendingDepthAtEnqueueP95,
            pendingDepthAtEnqueueP99,
            Interlocked.Read(ref _pendingDepthAtSignalCount),
            pendingDepthAtSignalP50,
            pendingDepthAtSignalP95,
            pendingDepthAtSignalP99,
            Interlocked.Read(ref _qos2InboundPublishCount),
            qos2InboundPublishToPubRecP50Microseconds,
            qos2InboundPublishToPubRecP95Microseconds,
            qos2InboundPublishToPubRecP99Microseconds,
            Interlocked.Read(ref _qos2PubRecReceiveCount),
            qos2OutboundPublishToPubRecP50Microseconds,
            qos2OutboundPublishToPubRecP95Microseconds,
            qos2OutboundPublishToPubRecP99Microseconds,
            qos2PubRecToPubCompP50Microseconds,
            qos2PubRecToPubCompP95Microseconds,
            qos2PubRecToPubCompP99Microseconds,
            qos2InflightToPubCompP50Microseconds,
            qos2InflightToPubCompP95Microseconds,
            qos2InflightToPubCompP99Microseconds,
            qos2InflightDepthP50,
            qos2InflightDepthP95,
            qos2InflightDepthP99,
            Interlocked.Read(ref _ackShardWaitPubRecCount),
            ackShardWaitPubRecP50Microseconds,
            ackShardWaitPubRecP95Microseconds,
            ackShardWaitPubRecP99Microseconds,
            Interlocked.Read(ref _ackShardWaitPubRelCount),
            ackShardWaitPubRelP50Microseconds,
            ackShardWaitPubRelP95Microseconds,
            ackShardWaitPubRelP99Microseconds,
            Interlocked.Read(ref _ackShardWaitPubCompCount),
            ackShardWaitPubCompP50Microseconds,
            ackShardWaitPubCompP95Microseconds,
            ackShardWaitPubCompP99Microseconds,
            Interlocked.Read(ref _qos1PublishAckCount),
            qos1PublishToInboundQueuedP50Microseconds,
            qos1PublishToInboundQueuedP95Microseconds,
            qos1PublishToInboundQueuedP99Microseconds,
            qos1PublishDecodeP50Microseconds,
            qos1PublishDecodeP95Microseconds,
            qos1PublishDecodeP99Microseconds,
            qos1DecodedToInboundQueuedP50Microseconds,
            qos1DecodedToInboundQueuedP95Microseconds,
            qos1DecodedToInboundQueuedP99Microseconds,
            qos1InboundQueuedToPubAckSubmittedP50Microseconds,
            qos1InboundQueuedToPubAckSubmittedP95Microseconds,
            qos1InboundQueuedToPubAckSubmittedP99Microseconds,
            qos1PublishToPubAckSubmittedP50Microseconds,
            qos1PublishToPubAckSubmittedP95Microseconds,
            qos1PublishToPubAckSubmittedP99Microseconds,
            Interlocked.Read(ref _qos1PubAckDirectCount),
            Interlocked.Read(ref _qos1PubAckReservedCount),
            Interlocked.Read(ref _qos1PubAckQueuedCount),
            Interlocked.Read(ref _qos1PubAckFallbackCount),
            Interlocked.Read(ref _qos1PubAckFailureCount),
            Interlocked.Read(ref _qos1PubAckQueueWaitCount),
            qos1PubAckQueueWaitP50Microseconds,
            qos1PubAckQueueWaitP95Microseconds,
            qos1PubAckQueueWaitP99Microseconds,
            Interlocked.Read(ref _qos1PubAckWriteCount),
            qos1PubAckWriteP50Microseconds,
            qos1PubAckWriteP95Microseconds,
            qos1PubAckWriteP99Microseconds,
            Interlocked.Read(
                ref _transportAcceptedToFirstPublishDecodeCount),
            transportAcceptedToFirstPublishDecodeP50Microseconds,
            transportAcceptedToFirstPublishDecodeP95Microseconds,
            transportAcceptedToFirstPublishDecodeP99Microseconds,
            Interlocked.Read(ref _egressLargeMessageBatchDecisionCount),
            Interlocked.Read(ref _egressLargeMessageTarget2Count),
            Interlocked.Read(ref _egressLargeMessageTarget4Count),
            Interlocked.Read(ref _egressLargeMessageUpgradeCount),
            Interlocked.Read(ref _egressLargeMessageDowngradeCount),
            egressLargeMessageFlushEwmaP50Microseconds,
            egressLargeMessageFlushEwmaP95Microseconds,
            egressLargeMessageFlushEwmaP99Microseconds);
    }

    /// <summary>
    /// 记录出站排空。
    /// </summary>
    public void RecordEgressDrain()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _egressDrainCount);
        }
    }

    /// <summary>
    /// 记录没有待发数据的出站排空。
    /// </summary>
    public void RecordEgressEmptyDataDrain()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _egressEmptyDataDrainCount);
        }
    }

    /// <summary>
    /// 记录出站 Actor 从就绪到执行前的等待时间。
    /// </summary>
    /// <param name="elapsedTicks">等待时钟滴答。</param>
    public void RecordEgressReadyToExecute(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _egressReadyToExecuteCount);
        Interlocked.Add(
            ref _totalEgressReadyToExecuteTicks,
            elapsedTicks);
        InterlockedMax(
            ref _maxEgressReadyToExecuteTicks,
            elapsedTicks);
        _egressReadyHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录没有待发数据却被请求的出站信号。
    /// </summary>
    public void RecordEgressSignalWithoutPending()
    {
        if (_enabled)
        {
            Interlocked.Increment(
                ref _egressSignalWithoutPendingCount);
        }
    }

    /// <summary>
    /// 记录同步完成的出站 Flush 及其耗时。
    /// </summary>
    /// <param name="elapsedTicks">Flush 耗时时钟滴答。</param>
    public void RecordEgressSynchronousFlush(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _egressSynchronousFlushCount);
        Interlocked.Add(
            ref _totalEgressSynchronousFlushTicks,
            elapsedTicks);
        InterlockedMax(
            ref _maxEgressSynchronousFlushTicks,
            elapsedTicks);
        _egressSynchronousFlushHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录异步完成的出站 Flush 及其耗时。
    /// </summary>
    /// <param name="elapsedTicks">Flush 耗时时钟滴答。</param>
    public void RecordEgressAsynchronousFlush(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _egressAsynchronousFlushCount);
        Interlocked.Add(
            ref _totalEgressAsynchronousFlushTicks,
            elapsedTicks);
        InterlockedMax(
            ref _maxEgressAsynchronousFlushTicks,
            elapsedTicks);
        _egressAsynchronousFlushHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录完整 PUBLISH 输出路径耗时。
    /// </summary>
    /// <param name="elapsedTicks">输出路径耗时时钟滴答。</param>
    public void RecordEgressOutput(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Add(ref _totalEgressOutputTicks, elapsedTicks);
        InterlockedMax(ref _maxEgressOutputTicks, elapsedTicks);
        Interlocked.Increment(ref _egressOutputCount);
        _egressOutputHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录入站 QoS 2 PUBLISH 到 PUBREC 写出的耗时。
    /// </summary>
    /// <param name="elapsedTicks">耗时时钟滴答。</param>
    public void RecordQos2InboundPublish(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _qos2InboundPublishCount);
        _qos2InboundPublishToPubRecHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录订阅端 PUBLISH 写出到收到 PUBREC 的耗时。
    /// </summary>
    /// <param name="elapsedTicks">耗时时钟滴答。</param>
    public void RecordQos2OutboundPublishToPubRec(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _qos2PubRecReceiveCount);
        _qos2OutboundPublishToPubRecHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录收到 PUBREC 到收到 PUBCOMP 的耗时。
    /// </summary>
    /// <param name="elapsedTicks">耗时时钟滴答。</param>
    public void RecordQos2PubRecToPubComp(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        _qos2PubRecToPubCompHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录进入 inflight 到 PUBCOMP 完成的耗时。
    /// </summary>
    /// <param name="elapsedTicks">耗时时钟滴答。</param>
    public void RecordQos2InflightToPubComp(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        _qos2InflightToPubCompHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录 QoS 2 在 inflight 中的深度。
    /// </summary>
    /// <param name="depth">深度。</param>
    public void RecordQos2InflightDepth(int depth)
    {
        if (!_enabled)
        {
            return;
        }

        _qos2InflightDepthHistogram?.RecordValue(depth);
    }

    /// <summary>
    /// 记录确认从读循环进入会话分片的等待耗时。
    /// </summary>
    /// <param name="elapsedTicks">等待耗时时钟滴答。</param>
    /// <param name="packetType">确认报文类型。</param>
    public void RecordAcknowledgementShardWait(
        long elapsedTicks,
        MqttPacketType packetType)
    {
        if (!_enabled)
        {
            return;
        }

        switch (packetType)
        {
            case MqttPacketType.PubRec:
                Interlocked.Increment(ref _ackShardWaitPubRecCount);
                _ackShardWaitPubRecHistogram?.RecordTicks(elapsedTicks);
                break;
            case MqttPacketType.PubRel:
                Interlocked.Increment(ref _ackShardWaitPubRelCount);
                _ackShardWaitPubRelHistogram?.RecordTicks(elapsedTicks);
                break;
            case MqttPacketType.PubComp:
                Interlocked.Increment(ref _ackShardWaitPubCompCount);
                _ackShardWaitPubCompHistogram?.RecordTicks(elapsedTicks);
                break;
            default:
                break;
        }
    }

    /// <summary>
    /// 记录同一 Session 两次 Pending 入队之间的间隔。
    /// </summary>
    /// <param name="elapsedTicks">到达间隔时钟滴答。</param>
    public void RecordPendingArrivalGap(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _pendingArrivalGapCount);
        _pendingArrivalGapHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录消息入队后的 Pending 队列深度。
    /// </summary>
    /// <param name="depth">队列深度。</param>
    public void RecordPendingQueueDepthAtEnqueue(int depth)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _pendingDepthAtEnqueueCount);
        _pendingDepthAtEnqueueHistogram?.RecordValue(depth);
    }

    /// <summary>
    /// 记录发出 Egress 信号时的 Pending 队列深度。
    /// </summary>
    /// <param name="depth">队列深度。</param>
    public void RecordPendingQueueDepthAtSignal(int depth)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _pendingDepthAtSignalCount);
        _pendingDepthAtSignalHistogram?.RecordValue(depth);
    }

    /// <summary>
    /// 记录出站排空Timing。
    /// </summary>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordEgressDrainTiming(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Add(ref _totalEgressDrainTicks, elapsedTicks);
        InterlockedMax(ref _maxEgressDrainTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录待处理Selection。
    /// </summary>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordPendingSelection(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Add(ref _totalPendingSelectionTicks, elapsedTicks);
        InterlockedMax(ref _maxPendingSelectionTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录在途Update。
    /// </summary>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordInflightUpdate(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Add(ref _totalInflightUpdateTicks, elapsedTicks);
        InterlockedMax(ref _maxInflightUpdateTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录发布Encode。
    /// </summary>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordPublishEncode(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Add(ref _totalPublishEncodeTicks, elapsedTicks);
        InterlockedMax(ref _maxPublishEncodeTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录发布写入。
    /// </summary>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordPublishWrite(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Add(ref _totalPublishWriteTicks, elapsedTicks);
        InterlockedMax(ref _maxPublishWriteTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录出站ScheduledActor。
    /// </summary>
    public void RecordEgressScheduledActor()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _scheduledActorCount);
        }
    }

    /// <summary>
    /// 记录出站调度器轮次。
    /// </summary>
    /// <param name="actorCount">actor数量。</param>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordEgressSchedulerPass(
        int actorCount,
        long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _schedulerPassCount);
        Interlocked.Add(ref _scheduledActorPassCount, actorCount);
        Interlocked.Add(ref _totalEgressSchedulerTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录出站数据批次。
    /// </summary>
    /// <param name="messageCount">消息数量。</param>
    /// <param name="encodedBytes">encoded字节数。</param>
    public void RecordEgressDataBatch(
        int messageCount,
        long encodedBytes)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _egressDataBatchCount);
        Interlocked.Add(ref _egressBatchMessageCount, messageCount);
        Interlocked.Add(ref _egressBatchByteCount, encodedBytes);
        _egressBatchMessagesHistogram?.RecordValue(messageCount);
    }

    /// <summary>
    /// 记录一次大消息动态批次决策。
    /// </summary>
    /// <param name="targetMessages">目标批次消息数。</param>
    /// <param name="flushEwmaMicroseconds">当前 Flush EWMA，单位为微秒。</param>
    /// <param name="upgraded">本次是否升级。</param>
    /// <param name="downgraded">本次是否降级。</param>
    public void RecordEgressLargeMessageBatchDecision(
        int targetMessages,
        double flushEwmaMicroseconds,
        bool upgraded,
        bool downgraded)
    {
        if (!_enabled)
        {
            return;
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            targetMessages);
        ArgumentOutOfRangeException.ThrowIfNegative(
            flushEwmaMicroseconds);
        Interlocked.Increment(
            ref _egressLargeMessageBatchDecisionCount);
        if (targetMessages >= 4)
        {
            Interlocked.Increment(
                ref _egressLargeMessageTarget4Count);
        }
        else
        {
            Interlocked.Increment(
                ref _egressLargeMessageTarget2Count);
        }

        if (upgraded)
        {
            Interlocked.Increment(
                ref _egressLargeMessageUpgradeCount);
        }

        if (downgraded)
        {
            Interlocked.Increment(
                ref _egressLargeMessageDowngradeCount);
        }

        _egressLargeMessageFlushEwmaHistogram!.RecordValue(
            (long)Math.Ceiling(flushEwmaMicroseconds));
    }

    /// <summary>
    /// 记录出站FlushStart。
    /// </summary>
    public void RecordEgressFlushStart()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _egressFlushStartCount);
        }
    }

    /// <summary>
    /// 记录出站Signal。
    /// </summary>
    public void RecordEgressSignal()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _egressSignalCount);
        }
    }

    /// <summary>
    /// 记录EncodedPublishes。
    /// </summary>
    /// <param name="count">数量。</param>
    public void RecordEncodedPublishes(int count)
    {
        if (_enabled && count > 0)
        {
            Interlocked.Add(ref _encodedPublishCount, count);
        }
    }

    /// <summary>
    /// 记录FlushWait。
    /// </summary>
    public void RecordFlushWait()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _flushWaitCount);
        }
    }

    /// <summary>
    /// 记录Fanout调度器Enqueue。
    /// </summary>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordFanoutSchedulerEnqueue(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _fanoutSchedulerEnqueueCount);
        InterlockedMax(ref _maxFanoutSchedulerWaitTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录Fanout调度器轮次。
    /// </summary>
    /// <param name="batchCount">批次数量。</param>
    public void RecordFanoutSchedulerPass(int batchCount)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _fanoutSchedulerPassCount);
        Interlocked.Add(ref _fanoutSchedulerBatchCount, batchCount);
    }

    /// <summary>
    /// 记录Fanout调度器失败。
    /// </summary>
    public void RecordFanoutSchedulerFailure()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _fanoutSchedulerFailureCount);
        }
    }

    /// <summary>
    /// 记录Fanout失败。
    /// </summary>
    public void RecordFanoutFailure()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _fanoutFailureCount);
        }
    }

    /// <summary>
    /// 记录分片归属Violation。
    /// </summary>
    public void RecordShardOwnershipViolation()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _shardOwnershipViolationCount);
        }
    }

    /// <summary>
    /// 记录控制帧。
    /// </summary>
    /// <param name="direct">对应的 direct。</param>
    public void RecordControlFrame(bool direct)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _controlFrameCount);
        if (direct)
        {
            Interlocked.Increment(ref _controlFrameDirectCount);
        }
        else
        {
            Interlocked.Increment(ref _controlFrameQueuedCount);
        }
    }

    /// <summary>
    /// 记录控制批次。
    /// </summary>
    /// <param name="frameCount">帧数量。</param>
    /// <param name="elapsedTicks">elapsed时钟滴答。</param>
    public void RecordControlBatch(int frameCount, long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _controlBatchCount);
        Interlocked.Add(ref _controlBatchFrameSum, frameCount);
        InterlockedMax(ref _controlBatchFrameMax, frameCount);
        Interlocked.Add(ref _totalControlWriteTicks, elapsedTicks);
        InterlockedMax(ref _maxControlWriteTicks, elapsedTicks);
    }

    /// <summary>
    /// 记录确认。
    /// </summary>
    public void RecordAcknowledgement()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _ackWorkCount);
        }
    }

    /// <summary>
    /// 记录一个确认批次及其包含的确认数量。
    /// </summary>
    /// <param name="count">确认数量。</param>
    public void RecordAcknowledgementBatch(int count)
    {
        if (!_enabled || count <= 0)
        {
            return;
        }

        Interlocked.Increment(ref _acknowledgementBatchCount);
        Interlocked.Add(ref _acknowledgementViewCount, count);
        InterlockedMax(ref _maxAcknowledgementBatchSize, count);
    }

    /// <summary>
    /// 记录确认核心处理耗时。
    /// </summary>
    /// <param name="elapsedTicks">耗时时钟滴答。</param>
    public void RecordAcknowledgementCoreTiming(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Add(
            ref _totalAcknowledgementCoreTicks,
            elapsedTicks);
        InterlockedMax(
            ref _maxAcknowledgementCoreTicks,
            elapsedTicks);
    }

    /// <summary>
    /// 记录一次 Message Store 关闭时的快路径。
    /// </summary>
    public void RecordMessageStoreFastPath()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _messageStoreFastPathCount);
        }
    }

    /// <summary>
    /// 记录 QoS 1 PUBLISH 到入站入队、再到 PUBACK 提交的阶段耗时。
    /// </summary>
    /// <param name="publishToInboundQueuedTicks">PUBLISH 到入站入队的耗时。</param>
    /// <param name="inboundQueuedToPubAckSubmittedTicks">入站入队到 PUBACK 提交的耗时。</param>
    /// <param name="publishToPubAckSubmittedTicks">PUBLISH 到 PUBACK 提交的总耗时。</param>
    public void RecordQos1PublishAckStages(
        long publishToInboundQueuedTicks,
        long inboundQueuedToPubAckSubmittedTicks,
        long publishToPubAckSubmittedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _qos1PublishAckCount);
        _qos1PublishToInboundQueuedHistogram?.RecordTicks(
            publishToInboundQueuedTicks);
        _qos1InboundQueuedToPubAckSubmittedHistogram?.RecordTicks(
            inboundQueuedToPubAckSubmittedTicks);
        _qos1PublishToPubAckSubmittedHistogram?.RecordTicks(
            publishToPubAckSubmittedTicks);
    }

    /// <summary>
    /// 记录 QoS1 PUBLISH 解码耗时。
    /// </summary>
    /// <param name="elapsedTicks">解码耗时。</param>
    public void RecordQos1PublishDecode(long elapsedTicks)
    {
        if (_enabled)
        {
            _qos1PublishDecodeHistogram?.RecordTicks(elapsedTicks);
        }
    }

    /// <summary>
    /// 记录 QoS1 PUBLISH 解码完成到入站入队的时间。
    /// </summary>
    /// <param name="elapsedTicks">阶段耗时。</param>
    public void RecordQos1DecodedToInboundQueued(long elapsedTicks)
    {
        if (_enabled)
        {
            _qos1DecodedToInboundQueuedHistogram?.RecordTicks(
                elapsedTicks);
        }
    }

    /// <summary>
    /// 记录连接被 Broker 受理到首条 QoS1 PUBLISH 解码完成的时间。
    /// </summary>
    /// <param name="elapsedTicks">阶段耗时。</param>
    public void RecordTransportAcceptedToFirstPublishDecode(
        long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(
            ref _transportAcceptedToFirstPublishDecodeCount);
        _transportAcceptedToFirstPublishDecodeHistogram?
            .RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录 QoS 1 PUBACK 在控制队列中的等待耗时。
    /// </summary>
    /// <param name="elapsedTicks">等待耗时。</param>
    public void RecordQos1PubAckQueueWait(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _qos1PubAckQueueWaitCount);
        _qos1PubAckQueueWaitHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录 QoS 1 PUBACK 的实际写出耗时。
    /// </summary>
    /// <param name="elapsedTicks">写出耗时。</param>
    public void RecordQos1PubAckWrite(long elapsedTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _qos1PubAckWriteCount);
        _qos1PubAckWriteHistogram?.RecordTicks(elapsedTicks);
    }

    /// <summary>
    /// 记录一次 QoS 1 PUBACK 直接写出。
    /// </summary>
    public void RecordQos1PubAckDirect()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _qos1PubAckDirectCount);
        }
    }

    /// <summary>
    /// 记录一次 QoS 1 PUBACK 直接写预留。
    /// </summary>
    public void RecordQos1PubAckReserved()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _qos1PubAckReservedCount);
        }
    }

    /// <summary>
    /// 记录一次 QoS 1 PUBACK 进入控制队列。
    /// </summary>
    public void RecordQos1PubAckQueued()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _qos1PubAckQueuedCount);
        }
    }

    /// <summary>
    /// 记录一次 QoS 1 PUBACK 直写回退。
    /// </summary>
    public void RecordQos1PubAckFallback()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _qos1PubAckFallbackCount);
        }
    }

    /// <summary>
    /// 记录一次 QoS 1 PUBACK 路径失败。
    /// </summary>
    public void RecordQos1PubAckFailure()
    {
        if (_enabled)
        {
            Interlocked.Increment(ref _qos1PubAckFailureCount);
        }
    }

    /// <summary>
    /// 记录确认队列。
    /// </summary>
    /// <param name="queuedTimestampTicks">queued时间戳时钟滴答。</param>
    public void RecordAcknowledgementQueue(long queuedTimestampTicks)
    {
        if (!_enabled)
        {
            return;
        }

        long elapsed = System.Diagnostics.Stopwatch.GetTimestamp() -
            queuedTimestampTicks;
        if (elapsed < 0)
        {
            elapsed = 0;
        }

        Interlocked.Add(ref _totalAckWorkQueueTicks, elapsed);
        InterlockedMax(ref _maxAckWorkQueueTicks, elapsed);
    }

    /// <summary>
    /// 记录QosZeroRoute。
    /// </summary>
    /// <param name="direct">对应的 direct。</param>
    public void RecordQosZeroRoute(bool direct)
    {
        if (!_enabled)
        {
            return;
        }

        if (direct)
        {
            Interlocked.Increment(ref _qosZeroDirectCount);
        }
        else
        {
            Interlocked.Increment(ref _qosZeroDeferredCount);
        }
    }

    /// <summary>
    /// 记录正在等待 Flush 的编码字节。
    /// </summary>
    /// <param name="encodedBytes">编码字节数。</param>
    internal void RecordEgressFlushStarted(long encodedBytes)
    {
        if (!_enabled)
        {
            return;
        }

        int pendingCount = Interlocked.Increment(
            ref _currentEgressFlushPendingCount);
        long pendingBytes = Interlocked.Add(
            ref _currentEncodedBytesAwaitingFlush,
            encodedBytes);
        InterlockedMax(ref _maxEgressFlushPendingCount, pendingCount);
        InterlockedMax(ref _maxEncodedBytesAwaitingFlush, pendingBytes);
    }

    /// <summary>
    /// 记录一个 Flush 已完成。
    /// </summary>
    /// <param name="encodedBytes">编码字节数。</param>
    internal void RecordEgressFlushCompleted(long encodedBytes)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Decrement(ref _currentEgressFlushPendingCount);
        Interlocked.Add(
            ref _currentEncodedBytesAwaitingFlush,
            -encodedBytes);
    }

    /// <summary>
    /// 记录观测到的最大 Inflight 队列深度。
    /// </summary>
    /// <param name="depth">队列深度。</param>
    internal void RecordInflightQueueDepth(int depth)
    {
        if (_enabled)
        {
            InterlockedMax(ref _maxInflightQueueDepth, depth);
        }
    }

    /// <summary>
    /// 记录待处理队列Depth。
    /// </summary>
    /// <param name="depth">对应的 depth。</param>
    public void RecordPendingQueueDepth(int depth)
    {
        if (!_enabled)
        {
            return;
        }

        int current = Volatile.Read(ref _maxPendingQueueDepth);
        while (depth > current)
        {
            int observed = Interlocked.CompareExchange(
                ref _maxPendingQueueDepth,
                depth,
                current);
            if (observed == current)
            {
                return;
            }

            current = observed;
        }
    }

    /// <summary>
    /// 重置。
    /// </summary>
    public void Reset()
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Exchange(ref _publishCount, 0);
        Interlocked.Exchange(ref _localBatchCount, 0);
        Interlocked.Exchange(ref _remoteBatchCount, 0);
        Interlocked.Exchange(ref _deliveryCount, 0);
        Interlocked.Exchange(ref _totalFanoutTicks, 0);
        Interlocked.Exchange(ref _maxFanoutTicks, 0);
        Interlocked.Exchange(ref _egressSignalCount, 0);
        Interlocked.Exchange(ref _egressDrainCount, 0);
        Interlocked.Exchange(ref _egressEmptyDataDrainCount, 0);
        Interlocked.Exchange(ref _egressReadyToExecuteCount, 0);
        Interlocked.Exchange(ref _totalEgressReadyToExecuteTicks, 0);
        Interlocked.Exchange(ref _maxEgressReadyToExecuteTicks, 0);
        Interlocked.Exchange(ref _egressSynchronousFlushCount, 0);
        Interlocked.Exchange(ref _egressSignalWithoutPendingCount, 0);
        Interlocked.Exchange(ref _encodedPublishCount, 0);
        Interlocked.Exchange(ref _flushWaitCount, 0);
        Interlocked.Exchange(ref _maxPendingQueueDepth, 0);
        Interlocked.Exchange(ref _scheduledActorCount, 0);
        Interlocked.Exchange(ref _schedulerPassCount, 0);
        Interlocked.Exchange(ref _scheduledActorPassCount, 0);
        Interlocked.Exchange(ref _totalEgressSchedulerTicks, 0);
        Interlocked.Exchange(ref _totalEgressDrainTicks, 0);
        Interlocked.Exchange(ref _maxEgressDrainTicks, 0);
        Interlocked.Exchange(ref _egressDataBatchCount, 0);
        Interlocked.Exchange(ref _egressBatchMessageCount, 0);
        Interlocked.Exchange(ref _egressBatchByteCount, 0);
        Interlocked.Exchange(ref _egressFlushStartCount, 0);
        Interlocked.Exchange(ref _fanoutSchedulerEnqueueCount, 0);
        Interlocked.Exchange(ref _fanoutSchedulerPassCount, 0);
        Interlocked.Exchange(ref _fanoutSchedulerBatchCount, 0);
        Interlocked.Exchange(ref _fanoutSchedulerFailureCount, 0);
        Interlocked.Exchange(ref _maxFanoutSchedulerWaitTicks, 0);
        Interlocked.Exchange(ref _totalPendingSelectionTicks, 0);
        Interlocked.Exchange(ref _maxPendingSelectionTicks, 0);
        Interlocked.Exchange(ref _totalInflightUpdateTicks, 0);
        Interlocked.Exchange(ref _maxInflightUpdateTicks, 0);
        Interlocked.Exchange(ref _totalPublishEncodeTicks, 0);
        Interlocked.Exchange(ref _maxPublishEncodeTicks, 0);
        Interlocked.Exchange(ref _totalPublishWriteTicks, 0);
        Interlocked.Exchange(ref _maxPublishWriteTicks, 0);
        Interlocked.Exchange(ref _fanoutFailureCount, 0);
        Interlocked.Exchange(ref _shardOwnershipViolationCount, 0);
        Interlocked.Exchange(ref _controlFrameCount, 0);
        Interlocked.Exchange(ref _controlFrameDirectCount, 0);
        Interlocked.Exchange(ref _controlFrameQueuedCount, 0);
        Interlocked.Exchange(ref _controlBatchCount, 0);
        Interlocked.Exchange(ref _controlBatchFrameSum, 0);
        Interlocked.Exchange(ref _controlBatchFrameMax, 0);
        Interlocked.Exchange(ref _totalControlWriteTicks, 0);
        Interlocked.Exchange(ref _maxControlWriteTicks, 0);
        Interlocked.Exchange(ref _ackWorkCount, 0);
        Interlocked.Exchange(ref _totalAckWorkQueueTicks, 0);
        Interlocked.Exchange(ref _maxAckWorkQueueTicks, 0);
        Interlocked.Exchange(ref _qosZeroDirectCount, 0);
        Interlocked.Exchange(ref _qosZeroDeferredCount, 0);
        Interlocked.Exchange(ref _acknowledgementBatchCount, 0);
        Interlocked.Exchange(ref _acknowledgementViewCount, 0);
        Interlocked.Exchange(ref _maxAcknowledgementBatchSize, 0);
        Interlocked.Exchange(ref _totalAcknowledgementCoreTicks, 0);
        Interlocked.Exchange(ref _maxAcknowledgementCoreTicks, 0);
        Interlocked.Exchange(ref _messageStoreFastPathCount, 0);
        Interlocked.Exchange(ref _currentEgressFlushPendingCount, 0);
        Interlocked.Exchange(ref _currentEncodedBytesAwaitingFlush, 0);
        Interlocked.Exchange(ref _maxEgressFlushPendingCount, 0);
        Interlocked.Exchange(ref _maxEncodedBytesAwaitingFlush, 0);
        Interlocked.Exchange(ref _maxInflightQueueDepth, 0);
        Interlocked.Exchange(ref _egressAsynchronousFlushCount, 0);
        Interlocked.Exchange(ref _totalEgressSynchronousFlushTicks, 0);
        Interlocked.Exchange(ref _maxEgressSynchronousFlushTicks, 0);
        Interlocked.Exchange(ref _totalEgressAsynchronousFlushTicks, 0);
        Interlocked.Exchange(ref _maxEgressAsynchronousFlushTicks, 0);
        Interlocked.Exchange(ref _totalEgressOutputTicks, 0);
        Interlocked.Exchange(ref _maxEgressOutputTicks, 0);
        Interlocked.Exchange(ref _egressOutputCount, 0);
        Interlocked.Exchange(ref _pendingArrivalGapCount, 0);
        Interlocked.Exchange(ref _pendingDepthAtEnqueueCount, 0);
        Interlocked.Exchange(ref _pendingDepthAtSignalCount, 0);
        Interlocked.Exchange(ref _qos1PublishAckCount, 0);
        Interlocked.Exchange(ref _qos1PubAckDirectCount, 0);
        Interlocked.Exchange(ref _qos1PubAckReservedCount, 0);
        Interlocked.Exchange(ref _qos1PubAckQueuedCount, 0);
        Interlocked.Exchange(ref _qos1PubAckFallbackCount, 0);
        Interlocked.Exchange(ref _qos1PubAckFailureCount, 0);
        Interlocked.Exchange(ref _qos1PubAckQueueWaitCount, 0);
        Interlocked.Exchange(ref _qos1PubAckWriteCount, 0);
        Interlocked.Exchange(
            ref _transportAcceptedToFirstPublishDecodeCount,
            0);
        Interlocked.Exchange(
            ref _egressLargeMessageBatchDecisionCount,
            0);
        Interlocked.Exchange(
            ref _egressLargeMessageTarget2Count,
            0);
        Interlocked.Exchange(
            ref _egressLargeMessageTarget4Count,
            0);
        Interlocked.Exchange(
            ref _egressLargeMessageUpgradeCount,
            0);
        Interlocked.Exchange(
            ref _egressLargeMessageDowngradeCount,
            0);
        _egressReadyHistogram?.Clear();
        _egressBatchMessagesHistogram?.Clear();
        _egressLargeMessageFlushEwmaHistogram?.Clear();
        _egressSynchronousFlushHistogram?.Clear();
        _egressAsynchronousFlushHistogram?.Clear();
        _egressOutputHistogram?.Clear();
        _pendingArrivalGapHistogram?.Clear();
        _pendingDepthAtEnqueueHistogram?.Clear();
        _pendingDepthAtSignalHistogram?.Clear();
        _qos1PublishToInboundQueuedHistogram?.Clear();
        _qos1PublishDecodeHistogram?.Clear();
        _qos1DecodedToInboundQueuedHistogram?.Clear();
        _qos1InboundQueuedToPubAckSubmittedHistogram?.Clear();
        _qos1PublishToPubAckSubmittedHistogram?.Clear();
        _qos1PubAckQueueWaitHistogram?.Clear();
        _qos1PubAckWriteHistogram?.Clear();
        _transportAcceptedToFirstPublishDecodeHistogram?.Clear();
    }

    /// <summary>
    /// 释放诊断直方图使用的数组池资源。
    /// </summary>
    public void Dispose()
    {
        _egressReadyHistogram?.Dispose();
        _egressBatchMessagesHistogram?.Dispose();
        _egressLargeMessageFlushEwmaHistogram?.Dispose();
        _egressSynchronousFlushHistogram?.Dispose();
        _egressAsynchronousFlushHistogram?.Dispose();
        _egressOutputHistogram?.Dispose();
        _pendingArrivalGapHistogram?.Dispose();
        _pendingDepthAtEnqueueHistogram?.Dispose();
        _pendingDepthAtSignalHistogram?.Dispose();
        _qos1PublishToInboundQueuedHistogram?.Dispose();
        _qos1PublishDecodeHistogram?.Dispose();
        _qos1DecodedToInboundQueuedHistogram?.Dispose();
        _qos1InboundQueuedToPubAckSubmittedHistogram?.Dispose();
        _qos1PublishToPubAckSubmittedHistogram?.Dispose();
        _qos1PubAckQueueWaitHistogram?.Dispose();
        _qos1PubAckWriteHistogram?.Dispose();
        _transportAcceptedToFirstPublishDecodeHistogram?.Dispose();
    }

    /// <summary>
    /// 记录发布。
    /// </summary>
    /// <param name="localBatchCount">本地批次数量。</param>
    /// <param name="remoteBatchCount">远端批次数量。</param>
    /// <param name="deliveryCount">delivery数量。</param>
    /// <param name="elapsedTimestampTicks">elapsed时间戳时钟滴答。</param>
    public void RecordPublish(
        int localBatchCount,
        int remoteBatchCount,
        int deliveryCount,
        long elapsedTimestampTicks)
    {
        if (!_enabled)
        {
            return;
        }

        Interlocked.Increment(ref _publishCount);
        Interlocked.Add(ref _localBatchCount, localBatchCount);
        Interlocked.Add(ref _remoteBatchCount, remoteBatchCount);
        Interlocked.Add(ref _deliveryCount, deliveryCount);
        Interlocked.Add(ref _totalFanoutTicks, elapsedTimestampTicks);
        long current = Volatile.Read(ref _maxFanoutTicks);
        while (elapsedTimestampTicks > current)
        {
            long observed = Interlocked.CompareExchange(
                ref _maxFanoutTicks,
                elapsedTimestampTicks,
                current);
            if (observed == current)
            {
                return;
            }

            current = observed;
        }
    }

    /// <summary>
    /// 执行 InterlockedMax 对应的处理。
    /// </summary>
    /// <param name="target">目标。</param>
    /// <param name="value">值。</param>
    private static void InterlockedMax(ref long target, long value)
    {
        long current = Volatile.Read(ref target);
        while (value > current)
        {
            long observed = Interlocked.CompareExchange(
                ref target,
                value,
                current);
            if (observed == current)
            {
                return;
            }

            current = observed;
        }
    }

    /// <summary>
    /// 执行整数 InterlockedMax。
    /// </summary>
    /// <param name="target">目标。</param>
    /// <param name="value">值。</param>
    private static void InterlockedMax(ref int target, int value)
    {
        int current = Volatile.Read(ref target);
        while (value > current)
        {
            int observed = Interlocked.CompareExchange(
                ref target,
                value,
                current);
            if (observed == current)
            {
                return;
            }

            current = observed;
        }
    }
}
