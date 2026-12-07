using MqttZero.Server.Clients;

namespace MqttZero.Tests.Broker;

public sealed class MqttZeroPublishWritePolicyTests
{
    [Theory]
    [InlineData(0, false)]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(3, false)]
    public void LowFanoutCoversOneOrTwoConnections(
        int activeConnectionCount,
        bool expected)
    {
        Assert.Equal(
            expected,
            MqttZeroPublishWritePolicy.IsLowFanout(activeConnectionCount));
    }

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
    [InlineData(true, 1, 1, 32, true, 0)]
    [InlineData(true, 100, 1, 65536, false, 0)]
    [InlineData(false, 1, 1, 32, true, 0)]
    [InlineData(false, 2, 5, 32, false, 0)]
    [InlineData(false, 0, 2, 65536, false, 2)]
    [InlineData(false, 100, 1, 65536, false, 0)]
    [InlineData(false, 100, 1, 65535, true, 1)]
    [InlineData(false, 100, 1, 65535, false, 2)]
    [InlineData(false, 100, 2, 32, true, 1)]
    [InlineData(false, 100, 2, 65536, true, 2)]
    public void ResolveFollowsTheWriteModeTable(
        bool isWebSocket,
        int activeConnectionCount,
        int messageCount,
        int payloadLength,
        bool propertiesIsEmpty,
        int expectedMode)
    {
        Assert.Equal(
            (MqttZeroPublishWriteMode)expectedMode,
            MqttZeroPublishWritePolicy.Resolve(
                isWebSocket,
                activeConnectionCount,
                messageCount,
                payloadLength,
                propertiesIsEmpty));
    }
}
