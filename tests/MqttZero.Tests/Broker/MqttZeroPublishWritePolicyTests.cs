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
            MqttZeroPublishWritePolicy.ResolveSingle(
                isWebSocket));
    }

    [Theory]
    [InlineData(true, 32, false, 0)]
    [InlineData(true, 65536, true, 0)]
    [InlineData(false, 65536, false, 0)]
    [InlineData(false, 65536, true, 0)]
    [InlineData(false, 65535, true, 1)]
    [InlineData(false, 65535, false, 2)]
    [InlineData(false, 32, true, 1)]
    [InlineData(false, 32, false, 2)]
    public void ResolveFollowsTheWriteModeTable(
        bool isWebSocket,
        int payloadLength,
        bool propertiesIsEmpty,
        int expectedMode)
    {
        Assert.Equal(
            (MqttZeroPublishWriteMode)expectedMode,
            MqttZeroPublishWritePolicy.Resolve(
                isWebSocket,
                payloadLength,
                propertiesIsEmpty));
    }
}
