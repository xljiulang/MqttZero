using MqttZero.Server;
using System.Buffers;
using System.Diagnostics;

namespace MqttZero.Tests.Broker;

public sealed class FanoutDiagnosticsTests
{
    [Fact]
    public void MicrosecondHistogramUsesExactLinearBuckets()
    {
        using MqttZeroMicrosecondHistogram histogram = new();
        long[] microseconds = [0, 1, 10, 1_000, 10_000];
        foreach (long value in microseconds)
        {
            histogram.RecordTicks(ToStopwatchTicks(value));
        }

        Assert.Equal(10_000, histogram.GetPercentileMicroseconds(1));
        Assert.Equal(10, histogram.GetPercentileMicroseconds(0.50));
        Assert.Equal(10_000, histogram.GetPercentileMicroseconds(0.99));
    }

    [Fact]
    public void MicrosecondHistogramSeparatesTailAndOverflow()
    {
        using MqttZeroMicrosecondHistogram histogram = new();
        histogram.RecordTicks(ToStopwatchTicks(20_000));
        histogram.RecordTicks(ToStopwatchTicks(21_000));
        histogram.RecordTicks(ToStopwatchTicks(1_000_000));
        histogram.RecordTicks(ToStopwatchTicks(1_000_001));

        double p50 = histogram.GetPercentileMicroseconds(0.50);
        Assert.InRange(p50, 20_000, 22_000);
        Assert.Equal(
            1_000_001,
            histogram.GetPercentileMicroseconds(0.99));
    }

    [Fact]
    public void EmptyMicrosecondHistogramReturnsZero()
    {
        using MqttZeroMicrosecondHistogram histogram = new();

        Assert.Equal(0, histogram.GetPercentileMicroseconds(0.50));
        Assert.Equal(0, histogram.GetPercentileMicroseconds(0.99));
    }

    [Fact]
    public void DiagnosticsExposeReadyWaitAndBatchSizePercentiles()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordEgressReadyToExecute(
                ToStopwatchTicks(value));
            diagnostics.RecordEgressDataBatch(value, 1024);
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(50, snapshot.EgressReadyP50Microseconds);
        Assert.Equal(95, snapshot.EgressReadyP95Microseconds);
        Assert.Equal(99, snapshot.EgressReadyP99Microseconds);
        Assert.Equal(50, snapshot.EgressBatchP50Messages);
        Assert.Equal(95, snapshot.EgressBatchP95Messages);
        Assert.Equal(99, snapshot.EgressBatchP99Messages);
        diagnostics.Dispose();
    }

    [Fact]
    public void AdaptiveLargeMessageBatchMetricsAreSummarized()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordEgressLargeMessageBatchDecision(
            targetMessages: 2,
            flushEwmaMicroseconds: 800,
            upgraded: false,
            downgraded: false);
        diagnostics.RecordEgressLargeMessageBatchDecision(
            targetMessages: 4,
            flushEwmaMicroseconds: 1_200,
            upgraded: true,
            downgraded: false);
        diagnostics.RecordEgressLargeMessageBatchDecision(
            targetMessages: 2,
            flushEwmaMicroseconds: 3_500,
            upgraded: false,
            downgraded: true);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(3, snapshot.EgressLargeMessageBatchDecisionCount);
        Assert.Equal(2, snapshot.EgressLargeMessageTarget2Count);
        Assert.Equal(1, snapshot.EgressLargeMessageTarget4Count);
        Assert.Equal(1, snapshot.EgressLargeMessageUpgradeCount);
        Assert.Equal(1, snapshot.EgressLargeMessageDowngradeCount);
        Assert.Equal(
            1_200,
            snapshot.EgressLargeMessageFlushEwmaP50Microseconds);
        Assert.Equal(
            3_500,
            snapshot.EgressLargeMessageFlushEwmaP99Microseconds);
    }

    [Fact]
    public void DiagnosticsTrackFlushAndOutputTimings()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordEgressSynchronousFlush(
            ToStopwatchTicks(5));
        diagnostics.RecordEgressAsynchronousFlush(
            ToStopwatchTicks(12));
        diagnostics.RecordEgressOutput(
            ToStopwatchTicks(25));

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(1, snapshot.EgressSynchronousFlushCount);
        Assert.Equal(
            5,
            snapshot.EgressSynchronousFlushP50Microseconds);
        Assert.Equal(
            ToStopwatchTicks(5),
            snapshot.TotalEgressSynchronousFlushTicks);
        Assert.Equal(
            ToStopwatchTicks(5),
            snapshot.MaxEgressSynchronousFlushTicks);
        Assert.Equal(1, snapshot.EgressAsynchronousFlushCount);
        Assert.Equal(
            12,
            snapshot.EgressAsynchronousFlushP50Microseconds);
        Assert.Equal(
            ToStopwatchTicks(12),
            snapshot.TotalEgressAsynchronousFlushTicks);
        Assert.Equal(
            ToStopwatchTicks(12),
            snapshot.MaxEgressAsynchronousFlushTicks);
        Assert.Equal(
            25,
            snapshot.EgressOutputP50Microseconds);
        Assert.Equal(1, snapshot.EgressOutputCount);
        Assert.Equal(
            ToStopwatchTicks(25),
            snapshot.TotalEgressOutputTicks);
        Assert.Equal(
            ToStopwatchTicks(25),
            snapshot.MaxEgressOutputTicks);
        diagnostics.Dispose();
    }

    [Fact]
    public void DiagnosticsTrackPendingArrivalAndDepthPercentiles()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordPendingArrivalGap(
            ToStopwatchTicks(7));
        diagnostics.RecordPendingQueueDepthAtEnqueue(3);
        diagnostics.RecordPendingQueueDepthAtSignal(2);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(1, snapshot.PendingArrivalGapCount);
        Assert.Equal(
            7,
            snapshot.PendingArrivalGapP50Microseconds);
        Assert.Equal(1, snapshot.PendingQueueDepthAtEnqueueCount);
        Assert.Equal(
            3,
            snapshot.PendingQueueDepthAtEnqueueP50);
        Assert.Equal(1, snapshot.PendingQueueDepthAtSignalCount);
        Assert.Equal(
            2,
            snapshot.PendingQueueDepthAtSignalP50);
        diagnostics.Dispose();
    }

    [Fact]
    public void MicrosecondHistogramDisposeClearsAndReturnsBuckets()
    {
        TrackingIntArrayPool pool = new();
        MqttZeroMicrosecondHistogram histogram = new(pool);
        histogram.RecordTicks(ToStopwatchTicks(42));

        histogram.Dispose();
        histogram.Dispose();

        Assert.Equal(1, pool.ReturnCount);
        Assert.NotNull(pool.Returned);
        Assert.All(pool.Returned!, value => Assert.Equal(0, value));
    }

    [Fact]
    public void SnapshotCountsOnePublishAndItsBatches()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordPublish(
            localBatchCount: 1,
            remoteBatchCount: 7,
            deliveryCount: 100,
            elapsedTimestampTicks: 50);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(1, snapshot.PublishCount);
        Assert.Equal(1, snapshot.LocalBatchCount);
        Assert.Equal(7, snapshot.RemoteBatchCount);
        Assert.Equal(100, snapshot.DeliveryCount);
        Assert.Equal(50, snapshot.TotalFanoutTicks);
        Assert.Equal(50, snapshot.MaxFanoutTicks);
    }

    [Fact]
    public void DisabledDiagnosticsDoNotRecord()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(false);

        diagnostics.RecordPublish(1, 7, 100, 50);
        diagnostics.RecordEgressSignal();
        diagnostics.RecordEgressDrain();
        diagnostics.RecordEncodedPublishes(100);
        diagnostics.RecordFlushWait();
        diagnostics.RecordPendingQueueDepth(1000);
        diagnostics.RecordEgressSignalWithoutPending();
        diagnostics.RecordEgressReadyToExecute(10);
        diagnostics.RecordEgressEmptyDataDrain();
        diagnostics.RecordEgressSynchronousFlush(
            ToStopwatchTicks(1));
        diagnostics.RecordEgressAsynchronousFlush(
            ToStopwatchTicks(1));
        diagnostics.RecordEgressOutput(
            ToStopwatchTicks(1));
        diagnostics.RecordPendingArrivalGap(
            ToStopwatchTicks(1));
        diagnostics.RecordPendingQueueDepthAtEnqueue(1);
        diagnostics.RecordPendingQueueDepthAtSignal(1);
        diagnostics.RecordAcknowledgementBatch(2);
        diagnostics.RecordAcknowledgementCoreTiming(1);
        diagnostics.RecordMessageStoreFastPath();

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(0, snapshot.PublishCount);
        Assert.Equal(0, snapshot.EgressSignalCount);
        Assert.Equal(0, snapshot.EgressSignalWithoutPendingCount);
        Assert.Equal(0, snapshot.EgressReadyToExecuteCount);
        Assert.Equal(0, snapshot.EgressReadyP50Microseconds);
        Assert.Equal(0, snapshot.EgressReadyP99Microseconds);
        Assert.Equal(0, snapshot.EgressBatchP50Messages);
        Assert.Equal(0, snapshot.EgressBatchP99Messages);
        Assert.Equal(0, snapshot.EgressEmptyDataDrainCount);
        Assert.Equal(0, snapshot.EgressSynchronousFlushCount);
        Assert.Equal(0, snapshot.EgressAsynchronousFlushCount);
        Assert.Equal(0, snapshot.TotalEgressSynchronousFlushTicks);
        Assert.Equal(0, snapshot.TotalEgressAsynchronousFlushTicks);
        Assert.Equal(0, snapshot.EgressOutputCount);
        Assert.Equal(0, snapshot.PendingArrivalGapCount);
        Assert.Equal(0, snapshot.PendingQueueDepthAtEnqueueCount);
        Assert.Equal(0, snapshot.PendingQueueDepthAtSignalCount);
        Assert.Equal(0, snapshot.AcknowledgementBatchCount);
        Assert.Equal(0, snapshot.AcknowledgementViewCount);
        Assert.Equal(0, snapshot.TotalAcknowledgementCoreTicks);
        Assert.Equal(0, snapshot.MessageStoreFastPathCount);
        Assert.Equal(0, snapshot.MaxPendingQueueDepth);
    }

    [Fact]
    public void DiagnosticsTrackEncodedBytesUntilFlushCompletes()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordEgressFlushStarted(64 * 1024);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(1, snapshot.CurrentEgressFlushPendingCount);
        Assert.Equal(
            64 * 1024,
            snapshot.CurrentEncodedBytesAwaitingFlush);
        Assert.Equal(1, snapshot.MaxEgressFlushPendingCount);
        Assert.Equal(
            64 * 1024,
            snapshot.MaxEncodedBytesAwaitingFlush);

        diagnostics.RecordEgressFlushCompleted(64 * 1024);

        snapshot = diagnostics.GetSnapshot();
        Assert.Equal(0, snapshot.CurrentEgressFlushPendingCount);
        Assert.Equal(0, snapshot.CurrentEncodedBytesAwaitingFlush);
    }

    [Fact]
    public void DiagnosticsTrackMaximumObservedQueueDepths()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordPendingQueueDepth(7);
        diagnostics.RecordInflightQueueDepth(3);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(7, snapshot.MaxObservedSessionPendingQueueDepth);
        Assert.Equal(3, snapshot.MaxObservedSessionInflightQueueDepth);
    }

    [Fact]
    public void DiagnosticsTrackEmptyEgressAndSchedulerWait()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordEgressSignalWithoutPending();
        diagnostics.RecordEgressReadyToExecute(40);
        diagnostics.RecordEgressReadyToExecute(7);
        diagnostics.RecordEgressEmptyDataDrain();
        diagnostics.RecordEgressSynchronousFlush(
            ToStopwatchTicks(1));
        diagnostics.RecordEgressAsynchronousFlush(
            ToStopwatchTicks(1));
        diagnostics.RecordEgressOutput(
            ToStopwatchTicks(1));
        diagnostics.RecordPendingArrivalGap(
            ToStopwatchTicks(1));
        diagnostics.RecordPendingQueueDepthAtEnqueue(1);
        diagnostics.RecordPendingQueueDepthAtSignal(1);
        diagnostics.RecordAcknowledgementBatch(2);
        diagnostics.RecordAcknowledgementCoreTiming(1);
        diagnostics.RecordMessageStoreFastPath();

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(1, snapshot.EgressSignalWithoutPendingCount);
        Assert.Equal(2, snapshot.EgressReadyToExecuteCount);
        Assert.Equal(47, snapshot.TotalEgressReadyToExecuteTicks);
        Assert.Equal(40, snapshot.MaxEgressReadyToExecuteTicks);
        Assert.Equal(1, snapshot.EgressEmptyDataDrainCount);
        Assert.Equal(1, snapshot.EgressSynchronousFlushCount);
    }

    [Fact]
    public void DiagnosticsTrackAcknowledgementBatchesAndStoreFastPath()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordAcknowledgementBatch(3);
        diagnostics.RecordAcknowledgementBatch(1);
        diagnostics.RecordAcknowledgementCoreTiming(20);
        diagnostics.RecordAcknowledgementCoreTiming(7);
        diagnostics.RecordMessageStoreFastPath();

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(2, snapshot.AcknowledgementBatchCount);
        Assert.Equal(4, snapshot.AcknowledgementViewCount);
        Assert.Equal(3, snapshot.MaxAcknowledgementBatchSize);
        Assert.Equal(27, snapshot.TotalAcknowledgementCoreTicks);
        Assert.Equal(20, snapshot.MaxAcknowledgementCoreTicks);
        Assert.Equal(1, snapshot.MessageStoreFastPathCount);
    }

    [Fact]
    public void SnapshotCountsEgressSchedulerAndBatchMetrics()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordEgressScheduledActor();
        diagnostics.RecordEgressSchedulerPass(actorCount: 3, 20);
        diagnostics.RecordEgressDrain();
        diagnostics.RecordEgressDrainTiming(15);
        diagnostics.RecordEgressDataBatch(messageCount: 8, encodedBytes: 4096);
        diagnostics.RecordEgressFlushStart();

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(1, snapshot.EgressScheduledActorCount);
        Assert.Equal(1, snapshot.EgressSchedulerPassCount);
        Assert.Equal(3, snapshot.EgressScheduledActorPassCount);
        Assert.Equal(20, snapshot.TotalEgressSchedulerTicks);
        Assert.Equal(1, snapshot.EgressDrainCount);
        Assert.Equal(15, snapshot.TotalEgressDrainTicks);
        Assert.Equal(15, snapshot.MaxEgressDrainTicks);
        Assert.Equal(1, snapshot.EgressDataBatchCount);
        Assert.Equal(8, snapshot.EgressBatchMessageCount);
        Assert.Equal(4096, snapshot.EgressBatchByteCount);
        Assert.Equal(1, snapshot.EgressFlushStartCount);
    }

    [Fact]
    public void SnapshotCountsFanoutSchedulerMetrics()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordFanoutSchedulerEnqueue(25);
        diagnostics.RecordFanoutSchedulerPass(batchCount: 4);
        diagnostics.RecordFanoutSchedulerFailure();
        diagnostics.RecordFanoutFailure();

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(1, snapshot.FanoutSchedulerEnqueueCount);
        Assert.Equal(1, snapshot.FanoutSchedulerPassCount);
        Assert.Equal(4, snapshot.FanoutSchedulerBatchCount);
        Assert.Equal(1, snapshot.FanoutSchedulerFailureCount);
        Assert.Equal(1, snapshot.FanoutFailureCount);
        Assert.Equal(
            25d * 1_000_000d / System.Diagnostics.Stopwatch.Frequency,
            snapshot.MaxFanoutSchedulerWaitMicroseconds);
    }

    [Fact]
    public void SnapshotCountsSendStageAttribution()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordPendingSelection(12);
        diagnostics.RecordInflightUpdate(13);
        diagnostics.RecordPublishEncode(14);
        diagnostics.RecordPublishWrite(15);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(12, snapshot.TotalPendingSelectionTicks);
        Assert.Equal(13, snapshot.TotalInflightUpdateTicks);
        Assert.Equal(14, snapshot.TotalPublishEncodeTicks);
        Assert.Equal(15, snapshot.TotalPublishWriteTicks);
    }

    [Fact]
    public void SnapshotCountsShardOwnershipViolations()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

        diagnostics.RecordShardOwnershipViolation();

        Assert.Equal(
            1,
            diagnostics.GetSnapshot().ShardOwnershipViolationCount);
    }

    [Fact]
    public void ResetClearsAllDiagnostics()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        diagnostics.RecordPublish(1, 2, 3, 4);
        diagnostics.RecordEgressSignal();
        diagnostics.RecordEgressSignalWithoutPending();
        diagnostics.RecordEgressReadyToExecute(2);
        diagnostics.RecordEgressEmptyDataDrain();
        diagnostics.RecordEgressSynchronousFlush(
            ToStopwatchTicks(1));
        diagnostics.RecordEgressScheduledActor();
        diagnostics.RecordEgressSchedulerPass(1, 2);
        diagnostics.RecordEgressDrain();
        diagnostics.RecordEgressDrainTiming(3);
        diagnostics.RecordEgressDataBatch(4, 5);
        diagnostics.RecordEgressFlushStart();
        diagnostics.RecordFlushWait();
        diagnostics.RecordPendingQueueDepth(6);
        diagnostics.RecordInflightQueueDepth(5);
        diagnostics.RecordEgressFlushStarted(1024);
        diagnostics.RecordFanoutSchedulerEnqueue(7);
        diagnostics.RecordFanoutSchedulerPass(8);
        diagnostics.RecordFanoutSchedulerFailure();
        diagnostics.RecordFanoutFailure();
        diagnostics.RecordShardOwnershipViolation();

        diagnostics.Reset();
        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(0, snapshot.PublishCount);
        Assert.Equal(0, snapshot.EgressSignalCount);
        Assert.Equal(0, snapshot.EgressSignalWithoutPendingCount);
        Assert.Equal(0, snapshot.EgressReadyToExecuteCount);
        Assert.Equal(0, snapshot.EgressReadyP50Microseconds);
        Assert.Equal(0, snapshot.EgressReadyP99Microseconds);
        Assert.Equal(0, snapshot.EgressBatchP50Messages);
        Assert.Equal(0, snapshot.EgressBatchP99Messages);
        Assert.Equal(0, snapshot.EgressEmptyDataDrainCount);
        Assert.Equal(0, snapshot.EgressSynchronousFlushCount);
        Assert.Equal(0, snapshot.EgressAsynchronousFlushCount);
        Assert.Equal(0, snapshot.TotalEgressSynchronousFlushTicks);
        Assert.Equal(0, snapshot.TotalEgressAsynchronousFlushTicks);
        Assert.Equal(0, snapshot.EgressOutputCount);
        Assert.Equal(0, snapshot.PendingArrivalGapCount);
        Assert.Equal(0, snapshot.PendingQueueDepthAtEnqueueCount);
        Assert.Equal(0, snapshot.PendingQueueDepthAtSignalCount);
        Assert.Equal(0, snapshot.AcknowledgementBatchCount);
        Assert.Equal(0, snapshot.AcknowledgementViewCount);
        Assert.Equal(0, snapshot.MaxAcknowledgementBatchSize);
        Assert.Equal(0, snapshot.TotalAcknowledgementCoreTicks);
        Assert.Equal(0, snapshot.MaxAcknowledgementCoreTicks);
        Assert.Equal(0, snapshot.MessageStoreFastPathCount);
        Assert.Equal(0, snapshot.EgressScheduledActorCount);
        Assert.Equal(0, snapshot.EgressDrainCount);
        Assert.Equal(0, snapshot.EgressDataBatchCount);
        Assert.Equal(0, snapshot.EgressFlushStartCount);
        Assert.Equal(0, snapshot.FlushWaitCount);
        Assert.Equal(0, snapshot.MaxPendingQueueDepth);
        Assert.Equal(0, snapshot.MaxObservedSessionPendingQueueDepth);
        Assert.Equal(0, snapshot.MaxObservedSessionInflightQueueDepth);
        Assert.Equal(0, snapshot.CurrentEgressFlushPendingCount);
        Assert.Equal(0, snapshot.CurrentEncodedBytesAwaitingFlush);
        Assert.Equal(0, snapshot.FanoutSchedulerEnqueueCount);
        Assert.Equal(0, snapshot.FanoutSchedulerPassCount);
        Assert.Equal(0, snapshot.FanoutSchedulerBatchCount);
        Assert.Equal(0, snapshot.FanoutSchedulerFailureCount);
        Assert.Equal(0, snapshot.FanoutFailureCount);
        Assert.Equal(0, snapshot.MaxFanoutSchedulerWaitMicroseconds);
        Assert.Equal(0, snapshot.ShardOwnershipViolationCount);
    }

    private static long ToStopwatchTicks(long microseconds)
    {
        return microseconds * Stopwatch.Frequency / 1_000_000;
    }

    private sealed class TrackingIntArrayPool : ArrayPool<int>
    {
        public int ReturnCount { get; private set; }

        public int[]? Returned { get; private set; }

        public override int[] Rent(int minimumLength)
        {
            return new int[minimumLength];
        }

        public override void Return(
            int[] array,
            bool clearArray = false)
        {
            ReturnCount++;
            Returned = array;
            if (clearArray)
            {
                Array.Clear(array);
            }
        }
    }
}
