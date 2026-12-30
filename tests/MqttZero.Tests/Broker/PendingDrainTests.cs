using MqttZero.Server;

namespace MqttZero.Tests.Broker;

public sealed class PendingDrainTests
{
    [Fact]
    public async Task CompletingTheOnlyWorkItemCompletesTheWaiter()
    {
        MqttZeroPendingDrain drain = new();
        drain.Begin();
        ValueTask wait = drain.WaitAsync();

        Assert.Equal(1, drain.Count);
        Assert.False(wait.IsCompletedSuccessfully);

        drain.Complete();
        await wait.AsTask().WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        Assert.Equal(0, drain.Count);
    }

    [Fact]
    public async Task DrainWaitsForEveryWorkItemInTheEpisode()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        MqttZeroPendingDrain drain = new();
        drain.Begin();
        drain.Begin();
        Assert.Equal(2, drain.Count);

        Task wait = drain.WaitAsync().AsTask();
        drain.Complete();
        await Task.Delay(
            TimeSpan.FromMilliseconds(50),
            cancellationToken);
        Assert.False(wait.IsCompleted);

        drain.Complete();
        await wait.WaitAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
        Assert.Equal(0, drain.Count);
    }

    [Fact]
    public async Task WorkAddedWhileWaitingPreventsEarlyCompletion()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        MqttZeroPendingDrain drain = new();
        drain.Begin();
        Task wait = drain.WaitAsync().AsTask();

        drain.Begin();
        drain.Complete();
        await Task.Delay(
            TimeSpan.FromMilliseconds(50),
            cancellationToken);
        Assert.False(wait.IsCompleted);

        drain.Complete();
        await wait.WaitAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
    }

    [Fact]
    public async Task WaitReturnsImmediatelyWhenIdle()
    {
        MqttZeroPendingDrain drain = new();

        await drain.WaitAsync().AsTask().WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task WaiterCanBeReusedAcrossEpisodes()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        MqttZeroPendingDrain drain = new();
        for (int iteration = 0; iteration < 1000; iteration++)
        {
            drain.Begin();
            ValueTask wait = drain.WaitAsync();
            drain.Complete();
            await wait.AsTask().WaitAsync(
                TimeSpan.FromSeconds(5),
                cancellationToken);
            Assert.Equal(0, drain.Count);
        }
    }

    [Fact]
    public async Task ConcurrentBeginAndCompleteKeepTheCountBalanced()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        MqttZeroPendingDrain drain = new();
        int workers = 8;
        int iterations = 500;
        Task[] tasks = new Task[workers];
        for (int worker = 0; worker < workers; worker++)
        {
            tasks[worker] = Task.Run(
                () =>
                {
                    for (int iteration = 0;
                        iteration < iterations;
                        iteration++)
                    {
                        drain.Begin();
                        drain.Complete();
                    }
                },
                cancellationToken);
        }

        await Task.WhenAll(tasks).WaitAsync(
            TimeSpan.FromSeconds(30),
            cancellationToken);
        Assert.Equal(0, drain.Count);
        await drain.WaitAsync().AsTask().WaitAsync(
            TimeSpan.FromSeconds(5),
            cancellationToken);
    }

    [Fact]
    public void CompletingWhenIdleThrows()
    {
        MqttZeroPendingDrain drain = new();

        Assert.Throws<InvalidOperationException>(drain.Complete);
    }

    [Fact]
    public void OnlyOneDrainWaiterCanBeActive()
    {
        MqttZeroPendingDrain drain = new();
        drain.Begin();
#pragma warning disable CA2012 // The first waiter intentionally remains unconsumed.
        _ = drain.WaitAsync();
#pragma warning restore CA2012

        Assert.Throws<InvalidOperationException>(
            () =>
            {
#pragma warning disable CA2012 // The duplicate waiter is expected to throw.
                _ = drain.WaitAsync();
#pragma warning restore CA2012
            });
    }

    [Fact]
    public void BeginAndCompleteDoNotAllocateOnTheHotPath()
    {
        MqttZeroPendingDrain drain = new();
        drain.Begin();
        drain.Complete();

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1000; index++)
        {
            drain.Begin();
            drain.Complete();
        }

        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
    }
}
