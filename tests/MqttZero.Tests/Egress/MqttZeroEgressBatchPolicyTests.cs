using MqttZero.Server.Egress;

namespace MqttZero.Tests.Egress;

public sealed class MqttZeroEgressBatchPolicyTests
{
    [Theory]
    [InlineData(8 * 1024, 512 * 1024, 128)]
    [InlineData(32 * 1024, 256 * 1024, 2)]
    [InlineData(64 * 1024, 256 * 1024, 2)]
    public void ResolveUsesAdaptiveLargeMessageLimits(
        int encodedLength,
        int expectedBytes,
        int expectedMessages)
    {
        MqttZeroEgressBatchPolicy policy = new();
        (int bytes, int messages) =
            policy.Resolve(
                encodedLength,
                activeConnectionCount: 100,
                pendingDepth: 0,
                configuredBytes: 512 * 1024,
                configuredMessages: 128);

        Assert.Equal(expectedBytes, bytes);
        Assert.Equal(expectedMessages, messages);
    }

    [Fact]
    public void TwoLargeMessagesFitInResolvedByteBudget()
    {
        const int encodedLength = 64 * 1024 + 64;
        MqttZeroEgressBatchPolicy policy = new();

        (int bytes, int messages) =
            policy.Resolve(
                encodedLength,
                activeConnectionCount: 100,
                pendingDepth: 0,
                configuredBytes: 512 * 1024,
                configuredMessages: 128);

        Assert.Equal(2, messages);
        Assert.True(bytes >= encodedLength * 2);
    }

    [Fact]
    public void ResolvePreservesSmallerConfiguredLimits()
    {
        MqttZeroEgressBatchPolicy policy = new();
        (int bytes, int messages) =
            policy.Resolve(
                encodedLength: 64 * 1024,
                activeConnectionCount: 100,
                pendingDepth: 0,
                configuredBytes: 64 * 1024,
                configuredMessages: 1);

        Assert.Equal(64 * 1024, bytes);
        Assert.Equal(1, messages);
    }

    [Fact]
    public void ResolveKeepsConfiguredLimitsForSingleClient()
    {
        MqttZeroEgressBatchPolicy policy = new();
        (int bytes, int messages) =
            policy.Resolve(
                encodedLength: 64 * 1024,
                activeConnectionCount: 2,
                pendingDepth: 0,
                configuredBytes: 512 * 1024,
                configuredMessages: 128);

        Assert.Equal(512 * 1024, bytes);
        Assert.Equal(128, messages);
    }

    [Fact]
    public void ResolveUsesAdaptivePolicyAfterWarmupAndBacklog()
    {
        const int encodedLength = 64 * 1024 + 64;
        MqttZeroEgressBatchPolicy policy = new();
        for (int index = 0; index < 16; index++)
        {
            policy.ObserveFlush(500);
        }

        (int bytes, int messages) = (0, 0);
        for (int index = 0; index < 4; index++)
        {
            (bytes, messages) =
                policy.Resolve(
                    encodedLength,
                    activeConnectionCount: 100,
                    pendingDepth: 4,
                    configuredBytes: 512 * 1024,
                    configuredMessages: 128);
        }

        Assert.Equal(4, messages);
        Assert.Equal(512 * 1024, bytes);
    }
}
