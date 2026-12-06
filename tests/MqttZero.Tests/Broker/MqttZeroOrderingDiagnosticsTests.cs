using MqttZero.Server.Scheduling;

namespace MqttZero.Tests.Broker;

public sealed class MqttZeroOrderingDiagnosticsTests
{
    [Fact]
    public void KeepsFirstOrdinalRegressionForEachBoundary()
    {
        TextWriter originalError = Console.Error;
        Console.SetError(new StringWriter());
        MqttZeroOrderingDiagnostics diagnostics =
            new("session-1");
        try
        {
            diagnostics.Observe(
                MqttZeroOrderingBoundary.SessionEnqueue,
                1);
            diagnostics.Observe(
                MqttZeroOrderingBoundary.SessionEnqueue,
                3);
            diagnostics.Observe(
                MqttZeroOrderingBoundary.SessionEnqueue,
                2);
            diagnostics.Observe(
                MqttZeroOrderingBoundary.SessionEnqueue,
                4);

            MqttZeroOrderingAnomaly anomaly =
                Assert.IsType<MqttZeroOrderingAnomaly>(
                    diagnostics.FirstAnomaly);
            Assert.Equal(
                MqttZeroOrderingBoundary.SessionEnqueue,
                anomaly.Boundary);
            Assert.Equal(3, anomaly.PreviousOrdinal);
            Assert.Equal(2, anomaly.CurrentOrdinal);
        }
        finally
        {
            Console.SetError(originalError);
        }
    }

    [Fact]
    public void TracksEachPipelineBoundaryIndependently()
    {
        MqttZeroOrderingDiagnostics diagnostics =
            new("connection-1");

        diagnostics.Observe(
            MqttZeroOrderingBoundary.WriteGate,
            10);
        diagnostics.Observe(
            MqttZeroOrderingBoundary.PipeAdvance,
            9);

        Assert.Null(diagnostics.FirstAnomaly);
    }
}
