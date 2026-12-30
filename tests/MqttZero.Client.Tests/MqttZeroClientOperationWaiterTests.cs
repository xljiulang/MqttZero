using MqttZero.Client;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientOperationWaiterTests
{
    [Fact]
    public async Task CompletedWaiterReturnsToPool()
    {
        MqttZeroClientOperationWaiter<int> first =
            MqttZeroClientOperationWaiter<int>.Rent();
        ValueTask<int> result = first.AsValueTask();
        Assert.True(first.TrySetResult(42));
        Assert.Equal(42, await result);
        Assert.False(first.TrySetResult(43));
        first.Return();

        MqttZeroClientOperationWaiter<int> second =
            MqttZeroClientOperationWaiter<int>.Rent();
        Assert.Same(first, second);
        Assert.False(second.IsCompleted);
        ValueTask<int> secondResult = second.AsValueTask();
        Assert.True(second.TrySetResult(7));
        Assert.Equal(7, await secondResult);
        second.Return();
    }
}
