using MqttZero.Server.Egress;

namespace MqttZero.Tests.Egress;

public sealed class MqttZeroEgressAdaptiveBatchPolicyTests
{
    private const int EncodedLength = 64 * 1024 + 64;
    private const int ConfiguredBytes = 512 * 1024;
    private const int ConfiguredMessages = 128;

    [Fact]
    public void FastFlushAndSustainedBacklogUpgradeToFourMessages()
    {
        MqttZeroEgressBatchPolicy policy = new();
        ObserveFlushes(policy, count: 16, microseconds: 500);

        for (int index = 0; index < 3; index++)
        {
            _ = Resolve(policy, pendingDepth: 4);
            Assert.Equal(2, policy.TargetMessages);
        }

        (int bytes, int messages) =
            Resolve(policy, pendingDepth: 4);

        Assert.Equal(4, messages);
        Assert.Equal(512 * 1024, bytes);
        Assert.Equal(4, policy.TargetMessages);
        Assert.Equal(1, policy.UpgradeCount);
    }

    [Fact]
    public void SlowFlushNeverUpgrades()
    {
        MqttZeroEgressBatchPolicy policy = new();
        ObserveFlushes(policy, count: 16, microseconds: 2_500);

        for (int index = 0; index < 8; index++)
        {
            (_, int messages) =
                Resolve(policy, pendingDepth: 8);
            Assert.Equal(2, messages);
        }

        Assert.Equal(2, policy.TargetMessages);
        Assert.Equal(0, policy.UpgradeCount);
    }

    [Fact]
    public void SlowFlushImmediatelyDowngradesAnUpgradedPolicy()
    {
        MqttZeroEgressBatchPolicy policy =
            CreateUpgradedPolicy();

        policy.ObserveFlush(3_001);

        Assert.Equal(2, policy.TargetMessages);
        Assert.Equal(1, policy.DowngradeCount);
    }

    [Fact]
    public void FlushFailureImmediatelyDowngradesAnUpgradedPolicy()
    {
        MqttZeroEgressBatchPolicy policy =
            CreateUpgradedPolicy();

        policy.ObserveFailure();

        Assert.Equal(2, policy.TargetMessages);
        Assert.Equal(1, policy.DowngradeCount);
    }

    [Fact]
    public void MissingBacklogImmediatelyDowngradesAnUpgradedPolicy()
    {
        MqttZeroEgressBatchPolicy policy =
            CreateUpgradedPolicy();

        (_, int messages) = Resolve(policy, pendingDepth: 3);

        Assert.Equal(2, messages);
        Assert.Equal(2, policy.TargetMessages);
        Assert.Equal(1, policy.DowngradeCount);
    }

    [Fact]
    public void FewerThanSixteenFlushesCannotUpgrade()
    {
        MqttZeroEgressBatchPolicy policy = new();
        ObserveFlushes(policy, count: 15, microseconds: 500);

        for (int index = 0; index < 8; index++)
        {
            (_, int messages) =
                Resolve(policy, pendingDepth: 8);
            Assert.Equal(2, messages);
        }

        Assert.Equal(0, policy.UpgradeCount);
    }

    [Fact]
    public void SmallMessagesAndFewConnectionsKeepConfiguredLimits()
    {
        MqttZeroEgressBatchPolicy policy =
            CreateUpgradedPolicy();

        (int smallBytes, int smallMessages) =
            policy.Resolve(
                encodedLength: 8 * 1024,
                activeConnectionCount: 100,
                pendingDepth: 32,
                configuredBytes: ConfiguredBytes,
                configuredMessages: ConfiguredMessages);
        (int fewBytes, int fewMessages) =
            policy.Resolve(
                EncodedLength,
                activeConnectionCount: 2,
                pendingDepth: 32,
                ConfiguredBytes,
                ConfiguredMessages);

        Assert.Equal(ConfiguredBytes, smallBytes);
        Assert.Equal(ConfiguredMessages, smallMessages);
        Assert.Equal(ConfiguredBytes, fewBytes);
        Assert.Equal(ConfiguredMessages, fewMessages);
    }

    [Fact]
    public void ResetRestoresConservativeState()
    {
        MqttZeroEgressBatchPolicy policy =
            CreateUpgradedPolicy();

        policy.Reset();

        Assert.Equal(2, policy.TargetMessages);
        Assert.Equal(0, policy.ObservedFlushes);
        Assert.Equal(0, policy.UpgradeCount);
        Assert.Equal(0, policy.DowngradeCount);
    }

    [Fact]
    public void ResolveDoesNotAllocateAfterWarmup()
    {
        MqttZeroEgressBatchPolicy policy = new();
        ObserveFlushes(policy, count: 16, microseconds: 500);
        for (int index = 0; index < 16; index++)
        {
            _ = Resolve(policy, pendingDepth: 8);
            policy.Reset();
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        _ = Resolve(policy, pendingDepth: 8);

        Assert.Equal(
            0,
            GC.GetAllocatedBytesForCurrentThread() - before);
    }

    private static MqttZeroEgressBatchPolicy
        CreateUpgradedPolicy()
    {
        MqttZeroEgressBatchPolicy policy = new();
        ObserveFlushes(policy, count: 16, microseconds: 500);
        for (int index = 0; index < 4; index++)
        {
            _ = Resolve(policy, pendingDepth: 4);
        }

        Assert.Equal(4, policy.TargetMessages);
        return policy;
    }

    private static (int Bytes, int Messages) Resolve(
        MqttZeroEgressBatchPolicy policy,
        int pendingDepth)
    {
        return policy.Resolve(
            EncodedLength,
            activeConnectionCount: 100,
            pendingDepth,
            ConfiguredBytes,
            ConfiguredMessages);
    }

    private static void ObserveFlushes(
        MqttZeroEgressBatchPolicy policy,
        int count,
        long microseconds)
    {
        for (int index = 0; index < count; index++)
        {
            policy.ObserveFlush(microseconds);
        }
    }
}
