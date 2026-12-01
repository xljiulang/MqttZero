using MqttZero.Server.Broker;
using System.Diagnostics;

namespace MqttZero.Tests.Broker;

public sealed class Qos2DiagnosticsTests
{
    [Fact]
    public void RecordsInboundPublishToPubRec()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordQos2InboundPublish(
                ToStopwatchTicks(value));
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(100, snapshot.Qos2InboundPublishCount);
        Assert.Equal(
            50,
            snapshot.Qos2InboundPublishToPubRecP50Microseconds);
        Assert.Equal(
            95,
            snapshot.Qos2InboundPublishToPubRecP95Microseconds);
        Assert.Equal(
            99,
            snapshot.Qos2InboundPublishToPubRecP99Microseconds);
    }

    [Fact]
    public void RecordsOutboundPublishToPubRec()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordQos2OutboundPublishToPubRec(
                ToStopwatchTicks(value));
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(100, snapshot.Qos2PubRecReceiveCount);
        Assert.Equal(
            50,
            snapshot.Qos2OutboundPublishToPubRecP50Microseconds);
        Assert.Equal(
            95,
            snapshot.Qos2OutboundPublishToPubRecP95Microseconds);
        Assert.Equal(
            99,
            snapshot.Qos2OutboundPublishToPubRecP99Microseconds);
    }

    [Fact]
    public void RecordsPubRecToPubComp()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordQos2PubRecToPubComp(
                ToStopwatchTicks(value));
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(
            50,
            snapshot.Qos2PubRecToPubCompP50Microseconds);
        Assert.Equal(
            95,
            snapshot.Qos2PubRecToPubCompP95Microseconds);
        Assert.Equal(
            99,
            snapshot.Qos2PubRecToPubCompP99Microseconds);
    }

    [Fact]
    public void RecordsInflightToPubComp()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordQos2InflightToPubComp(
                ToStopwatchTicks(value));
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(
            50,
            snapshot.Qos2InflightToPubCompP50Microseconds);
        Assert.Equal(
            95,
            snapshot.Qos2InflightToPubCompP95Microseconds);
        Assert.Equal(
            99,
            snapshot.Qos2InflightToPubCompP99Microseconds);
    }

    [Fact]
    public void RecordsInflightDepth()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int depth = 1; depth <= 100; depth++)
        {
            diagnostics.RecordQos2InflightDepth(depth);
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(50, snapshot.Qos2InflightDepthP50);
        Assert.Equal(95, snapshot.Qos2InflightDepthP95);
        Assert.Equal(99, snapshot.Qos2InflightDepthP99);
    }

    [Fact]
    public void DisabledDiagnosticsKeepQos2CountersAtZero()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: false);
        diagnostics.RecordQos2InboundPublish(ToStopwatchTicks(10));
        diagnostics.RecordQos2OutboundPublishToPubRec(
            ToStopwatchTicks(10));
        diagnostics.RecordQos2PubRecToPubComp(ToStopwatchTicks(10));
        diagnostics.RecordQos2InflightToPubComp(ToStopwatchTicks(10));
        diagnostics.RecordQos2InflightDepth(8);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(0, snapshot.Qos2InboundPublishCount);
        Assert.Equal(0, snapshot.Qos2PubRecReceiveCount);
        Assert.Equal(
            0,
            snapshot.Qos2InboundPublishToPubRecP99Microseconds);
        Assert.Equal(
            0,
            snapshot.Qos2OutboundPublishToPubRecP99Microseconds);
        Assert.Equal(
            0,
            snapshot.Qos2PubRecToPubCompP99Microseconds);
        Assert.Equal(
            0,
            snapshot.Qos2InflightToPubCompP99Microseconds);
        Assert.Equal(0, snapshot.Qos2InflightDepthP99);
    }

    private static long ToStopwatchTicks(long microseconds)
    {
        return microseconds * Stopwatch.Frequency / 1_000_000;
    }
}
