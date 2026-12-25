using MqttZero.Server.Egress;

namespace MqttZero.Tests.Egress;

public sealed class MqttZeroEgressBatchBudgetTests
{
    [Fact]
    public void RejectsMessageCountBeyondLimit()
    {
        MqttZeroEgressBatchBudget budget = new(
            maximumBytes: 1024,
            maximumMessages: 2);

        Assert.True(budget.TryAdd(encodedBytes: 10));
        Assert.True(budget.TryAdd(encodedBytes: 10));
        Assert.False(budget.TryAdd(encodedBytes: 10));
        Assert.Equal(2, budget.MessageCount);
        Assert.Equal(20, budget.EncodedBytes);
    }

    [Fact]
    public void RejectsNextMessageThatExceedsByteLimit()
    {
        MqttZeroEgressBatchBudget budget = new(
            maximumBytes: 100,
            maximumMessages: 10);

        Assert.True(budget.TryAdd(encodedBytes: 80));
        Assert.False(budget.TryAdd(encodedBytes: 21));
        Assert.Equal(1, budget.MessageCount);
        Assert.Equal(80, budget.EncodedBytes);
    }

    [Fact]
    public void AllowsFirstMessageToExceedByteLimit()
    {
        MqttZeroEgressBatchBudget budget = new(
            maximumBytes: 100,
            maximumMessages: 10);

        Assert.True(budget.TryAdd(encodedBytes: 101));
        Assert.False(budget.TryAdd(encodedBytes: 1));
    }
}
