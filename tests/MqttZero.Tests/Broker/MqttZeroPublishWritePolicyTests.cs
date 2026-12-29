using MqttZero.Server.Clients;

namespace MqttZero.Tests.Broker;

public sealed class MqttZeroPublishWritePolicyTests
{
    [Theory]
    [InlineData(true, 0)]
    [InlineData(false, 2)]
    public void SinglePublishUsesTheSingleSpanOrTheStreamingEncoder(
        bool isWebSocket,
        int expectedMode)
    {
        Assert.Equal(
            (MqttZeroPublishWriteMode)expectedMode,
            MqttZeroPublishWritePolicy.SelectSingleMode(
                isWebSocket));
    }

    [Theory]
    [InlineData(true, 1, 8192, false, 0)]
    [InlineData(true, 2, 8192, true, 0)]
    [InlineData(false, 1, 8192, true, 1)]
    [InlineData(false, 1, 8192, false, 2)]
    [InlineData(false, 1, 16384, true, 1)]
    [InlineData(false, 1, 65536, false, 0)]
    [InlineData(false, 2, 8192, true, 1)]
    [InlineData(false, 2, 8192, false, 2)]
    [InlineData(false, 2, 16384, true, 0)]
    [InlineData(false, 2, 16384, false, 0)]
    [InlineData(false, 2, 32768, false, 0)]
    [InlineData(false, 2, 65536, true, 0)]
    public void ResolveFollowsTheWriteModeTable(
        bool isWebSocket,
        int availableProcessorCount,
        int payloadLength,
        bool propertiesIsEmpty,
        int expectedMode)
    {
        Assert.Equal(
            (MqttZeroPublishWriteMode)expectedMode,
            MqttZeroPublishWritePolicy.SelectMode(
                isWebSocket,
                availableProcessorCount,
                payloadLength,
                propertiesIsEmpty));
    }
}
