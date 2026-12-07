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
    [InlineData(true, 3)]
    [InlineData(false, 0)]
    public void SinglePublishUsesTheFullEncoderOrThePooledPacket(
        bool allowPacketFragmentation,
        int expectedMode)
    {
        Assert.Equal(
            (MqttZeroPublishWriteMode)expectedMode,
            MqttZeroPublishWritePolicy.ResolveSingle(
                allowPacketFragmentation));
    }

    [Theory]
    [InlineData(false, 1, 1, 32, true, 0)]
    [InlineData(false, 100, 1, 65536, false, 0)]
    [InlineData(true, 1, 5, 65536, false, 1)]
    [InlineData(true, 2, 5, 32, false, 1)]
    [InlineData(true, 0, 2, 65536, false, 3)]
    [InlineData(true, 100, 1, 65536, false, 1)]
    [InlineData(true, 100, 1, 65535, true, 2)]
    [InlineData(true, 100, 1, 65535, false, 3)]
    [InlineData(true, 100, 2, 32, true, 2)]
    [InlineData(true, 100, 2, 65536, true, 3)]
    public void ResolveFollowsTheWriteModeTable(
        bool allowPacketFragmentation,
        int activeConnectionCount,
        int messageCount,
        int payloadLength,
        bool propertiesIsEmpty,
        int expectedMode)
    {
        Assert.Equal(
            (MqttZeroPublishWriteMode)expectedMode,
            MqttZeroPublishWritePolicy.Resolve(
                allowPacketFragmentation,
                activeConnectionCount,
                messageCount,
                payloadLength,
                propertiesIsEmpty));
    }
}
