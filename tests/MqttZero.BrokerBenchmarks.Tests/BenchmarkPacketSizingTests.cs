using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks.Tests;

public sealed class BenchmarkPacketSizingTests
{
    [Theory]
    [InlineData(0, 8 * 1024, 8_175)]
    [InlineData(1, 8 * 1024, 8_173)]
    [InlineData(2, 8 * 1024, 8_173)]
    [InlineData(0, 16 * 1024, 16_367)]
    [InlineData(1, 16 * 1024, 16_365)]
    [InlineData(2, 16 * 1024, 16_365)]
    public void ResolvesPayloadThatProducesExactPacketSize(
        int qos,
        int targetPacketSize,
        int expectedPayloadSize)
    {
        int payloadSize = BenchmarkPacketSizing.ResolvePayloadSize(
            targetPacketSize,
            qos,
            MqttProtocolVersion.V500);

        Assert.Equal(expectedPayloadSize, payloadSize);
    }

    [Fact]
    public void RejectsPacketTooSmallForMqttHeader()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => BenchmarkPacketSizing.ResolvePayloadSize(
                targetPacketSize: 16,
                qos: 1,
                MqttProtocolVersion.V500));
    }
}
