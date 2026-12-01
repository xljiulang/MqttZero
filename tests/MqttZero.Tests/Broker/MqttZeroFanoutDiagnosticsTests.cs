using MqttZero.Server.Broker;

namespace MqttZero.Tests.Broker;

public sealed class MqttZeroFanoutDiagnosticsTests
{
    [Fact]
    public void DisabledDiagnosticsIgnoreEveryRecord()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(false);

        diagnostics.RecordControlFrame(direct: true);
        diagnostics.RecordControlFrame(direct: false);
        diagnostics.RecordControlBatch(2, 100);
        diagnostics.RecordAcknowledgement();
        diagnostics.RecordAcknowledgementQueue(
            System.Diagnostics.Stopwatch.GetTimestamp());
        diagnostics.RecordQosZeroRoute(direct: true);
        diagnostics.RecordQosZeroRoute(direct: false);
        diagnostics.RecordQos1PublishAckStages(1, 1, 1);
        diagnostics.RecordQos1PubAckQueueWait(1);
        diagnostics.RecordQos1PubAckWrite(1);
        diagnostics.RecordQos1PubAckDirect();
        diagnostics.RecordQos1PubAckReserved();
        diagnostics.RecordQos1PubAckQueued();
        diagnostics.RecordQos1PubAckFallback();
        diagnostics.RecordQos1PubAckFailure();
        diagnostics.RecordQos1PublishDecode(1);
        diagnostics.RecordQos1DecodedToInboundQueued(1);
        diagnostics.RecordTransportAcceptedToFirstPublishDecode(1);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(0, snapshot.ControlFrameCount);
        Assert.Equal(0, snapshot.ControlFrameDirectCount);
        Assert.Equal(0, snapshot.ControlFrameQueuedCount);
        Assert.Equal(0, snapshot.ControlBatchCount);
        Assert.Equal(0, snapshot.ControlBatchFrameSum);
        Assert.Equal(0, snapshot.ControlBatchFrameMax);
        Assert.Equal(0, snapshot.TotalControlWriteTicks);
        Assert.Equal(0, snapshot.MaxControlWriteTicks);
        Assert.Equal(0, snapshot.AckWorkCount);
        Assert.Equal(0, snapshot.TotalAckWorkQueueTicks);
        Assert.Equal(0, snapshot.MaxAckWorkQueueTicks);
        Assert.Equal(0, snapshot.QosZeroDirectCount);
        Assert.Equal(0, snapshot.QosZeroDeferredCount);
        Assert.Equal(0, snapshot.Qos1PublishAckCount);
        Assert.Equal(0, snapshot.Qos1PubAckDirectCount);
        Assert.Equal(0, snapshot.Qos1PubAckReservedCount);
        Assert.Equal(0, snapshot.Qos1PubAckQueuedCount);
        Assert.Equal(0, snapshot.Qos1PubAckFallbackCount);
        Assert.Equal(0, snapshot.Qos1PubAckFailureCount);
        Assert.Equal(0, snapshot.Qos1PubAckQueueWaitCount);
        Assert.Equal(0, snapshot.Qos1PubAckWriteCount);
        Assert.Equal(
            0,
            snapshot.TransportAcceptedToFirstPublishDecodeCount);
    }

    [Fact]
    public void EnabledDiagnosticsAggregateControlAndAcknowledgementWork()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(true);

        diagnostics.RecordControlFrame(direct: true);
        diagnostics.RecordControlFrame(direct: false);
        diagnostics.RecordControlFrame(direct: false);
        diagnostics.RecordControlBatch(2, 100);
        diagnostics.RecordControlBatch(1, 50);
        diagnostics.RecordAcknowledgement();
        diagnostics.RecordAcknowledgement();
        diagnostics.RecordAcknowledgementQueue(
            System.Diagnostics.Stopwatch.GetTimestamp());
        diagnostics.RecordQosZeroRoute(direct: true);
        diagnostics.RecordQosZeroRoute(direct: false);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(3, snapshot.ControlFrameCount);
        Assert.Equal(1, snapshot.ControlFrameDirectCount);
        Assert.Equal(2, snapshot.ControlFrameQueuedCount);
        Assert.Equal(2, snapshot.ControlBatchCount);
        Assert.Equal(3, snapshot.ControlBatchFrameSum);
        Assert.Equal(2, snapshot.ControlBatchFrameMax);
        Assert.Equal(150, snapshot.TotalControlWriteTicks);
        Assert.Equal(100, snapshot.MaxControlWriteTicks);
        Assert.Equal(2, snapshot.AckWorkCount);
        Assert.Equal(1, snapshot.QosZeroDirectCount);
        Assert.Equal(1, snapshot.QosZeroDeferredCount);
    }

    [Fact]
    public void ResetClearsTheControlCounters()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(true);
        diagnostics.RecordControlFrame(direct: true);
        diagnostics.RecordControlBatch(1, 10);
        diagnostics.RecordAcknowledgement();
        diagnostics.RecordQos1PublishAckStages(1, 1, 1);
        diagnostics.RecordQos1PubAckDirect();

        diagnostics.Reset();

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(0, snapshot.ControlFrameCount);
        Assert.Equal(0, snapshot.ControlBatchCount);
        Assert.Equal(0, snapshot.AckWorkCount);
        Assert.Equal(0, snapshot.Qos1PublishAckCount);
        Assert.Equal(0, snapshot.Qos1PubAckDirectCount);
    }

    [Fact]
    public void EnabledDiagnosticsAggregateQos1PublishAcknowledgementStages()
    {
        MqttZeroFanoutDiagnostics diagnostics = new(true);

        diagnostics.RecordQos1PublishAckStages(
            ToTicks(200),
            ToTicks(500),
            ToTicks(700));
        diagnostics.RecordQos1PubAckQueueWait(ToTicks(300));
        diagnostics.RecordQos1PubAckWrite(ToTicks(100));
        diagnostics.RecordQos1PubAckDirect();
        diagnostics.RecordQos1PubAckReserved();
        diagnostics.RecordQos1PubAckQueued();
        diagnostics.RecordQos1PubAckFallback();
        diagnostics.RecordQos1PubAckFailure();
        diagnostics.RecordQos1PublishDecode(ToTicks(50));
        diagnostics.RecordQos1DecodedToInboundQueued(ToTicks(75));
        diagnostics.RecordTransportAcceptedToFirstPublishDecode(
            ToTicks(100));

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();
        Assert.Equal(1, snapshot.Qos1PublishAckCount);
        Assert.True(
            snapshot.Qos1PublishToInboundQueuedP50Microseconds > 0);
        Assert.True(
            snapshot.Qos1InboundQueuedToPubAckSubmittedP50Microseconds >
            0);
        Assert.True(
            snapshot.Qos1PublishToPubAckSubmittedP50Microseconds > 0);
        Assert.Equal(1, snapshot.Qos1PubAckDirectCount);
        Assert.Equal(1, snapshot.Qos1PubAckReservedCount);
        Assert.Equal(1, snapshot.Qos1PubAckQueuedCount);
        Assert.Equal(1, snapshot.Qos1PubAckFallbackCount);
        Assert.Equal(1, snapshot.Qos1PubAckFailureCount);
        Assert.Equal(1, snapshot.Qos1PubAckQueueWaitCount);
        Assert.True(snapshot.Qos1PubAckQueueWaitP50Microseconds > 0);
        Assert.Equal(1, snapshot.Qos1PubAckWriteCount);
        Assert.True(snapshot.Qos1PubAckWriteP50Microseconds > 0);
        Assert.True(snapshot.Qos1PublishDecodeP50Microseconds > 0);
        Assert.True(
            snapshot.Qos1DecodedToInboundQueuedP50Microseconds > 0);
        Assert.Equal(
            1,
            snapshot.TransportAcceptedToFirstPublishDecodeCount);
        Assert.True(
            snapshot.TransportAcceptedToFirstPublishDecodeP50Microseconds >
            0);
    }

    private static long ToTicks(int microseconds)
    {
        return microseconds *
            System.Diagnostics.Stopwatch.Frequency /
            1_000_000;
    }
}
