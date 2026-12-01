using MqttZero.Protocol;
using MqttZero.Server.Broker;
using System.Diagnostics;

namespace MqttZero.Tests.Broker;

public sealed class AcknowledgementShardWaitTests
{
    [Fact]
    public void RecordsPubRecWait()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordAcknowledgementShardWait(
                ToStopwatchTicks(value),
                MqttPacketType.PubRec);
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(100, snapshot.AckShardWaitPubRecCount);
        Assert.Equal(
            50,
            snapshot.AckShardWaitPubRecP50Microseconds);
        Assert.Equal(
            95,
            snapshot.AckShardWaitPubRecP95Microseconds);
        Assert.Equal(
            99,
            snapshot.AckShardWaitPubRecP99Microseconds);
    }

    [Fact]
    public void RecordsPubRelWait()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordAcknowledgementShardWait(
                ToStopwatchTicks(value),
                MqttPacketType.PubRel);
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(100, snapshot.AckShardWaitPubRelCount);
        Assert.Equal(
            50,
            snapshot.AckShardWaitPubRelP50Microseconds);
        Assert.Equal(
            95,
            snapshot.AckShardWaitPubRelP95Microseconds);
        Assert.Equal(
            99,
            snapshot.AckShardWaitPubRelP99Microseconds);
    }

    [Fact]
    public void RecordsPubCompWait()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        for (int value = 1; value <= 100; value++)
        {
            diagnostics.RecordAcknowledgementShardWait(
                ToStopwatchTicks(value),
                MqttPacketType.PubComp);
        }

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(100, snapshot.AckShardWaitPubCompCount);
        Assert.Equal(
            50,
            snapshot.AckShardWaitPubCompP50Microseconds);
        Assert.Equal(
            95,
            snapshot.AckShardWaitPubCompP95Microseconds);
        Assert.Equal(
            99,
            snapshot.AckShardWaitPubCompP99Microseconds);
    }

    [Fact]
    public void IgnoresPacketTypesOutsideQos2Handshake()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        diagnostics.RecordAcknowledgementShardWait(
            ToStopwatchTicks(10),
            MqttPacketType.PubAck);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(0, snapshot.AckShardWaitPubRecCount);
        Assert.Equal(0, snapshot.AckShardWaitPubRelCount);
        Assert.Equal(0, snapshot.AckShardWaitPubCompCount);
    }

    [Fact]
    public void DisabledDiagnosticsKeepWaitCountersAtZero()
    {
        using MqttZeroFanoutDiagnostics diagnostics = new(enabled: false);
        diagnostics.RecordAcknowledgementShardWait(
            ToStopwatchTicks(10),
            MqttPacketType.PubRec);
        diagnostics.RecordAcknowledgementShardWait(
            ToStopwatchTicks(10),
            MqttPacketType.PubRel);
        diagnostics.RecordAcknowledgementShardWait(
            ToStopwatchTicks(10),
            MqttPacketType.PubComp);

        MqttZeroFanoutDiagnosticsSnapshot snapshot =
            diagnostics.GetSnapshot();

        Assert.Equal(0, snapshot.AckShardWaitPubRecCount);
        Assert.Equal(0, snapshot.AckShardWaitPubRelCount);
        Assert.Equal(0, snapshot.AckShardWaitPubCompCount);
        Assert.Equal(
            0,
            snapshot.AckShardWaitPubRecP99Microseconds);
        Assert.Equal(
            0,
            snapshot.AckShardWaitPubRelP99Microseconds);
        Assert.Equal(
            0,
            snapshot.AckShardWaitPubCompP99Microseconds);
    }

    private static long ToStopwatchTicks(long microseconds)
    {
        return microseconds * Stopwatch.Frequency / 1_000_000;
    }
}
