using MqttZero.Memory;
using System.Collections.Concurrent;

namespace MqttZero.Tests.Memory;

public sealed class MqttZeroBoundedObjectPoolTests
{
    [Fact]
    public void PoolDropsObjectsAboveCapacity()
    {
        MqttZeroBoundedObjectPool<object> pool = new(2);
        object first = new();
        object second = new();
        object third = new();

        Assert.True(pool.Return(first));
        Assert.True(pool.Return(second));
        Assert.False(pool.Return(third));
        Assert.Equal(2, pool.Count);

        Assert.True(pool.TryRent(out object? rentedFirst));
        Assert.Same(first, rentedFirst);
        Assert.True(pool.TryRent(out object? rentedSecond));
        Assert.Same(second, rentedSecond);
        Assert.False(pool.TryRent(out _));
    }

    [Fact(Timeout = 10_000)]
    public void ConcurrentReturnsNeverExceedCapacity()
    {
        const int capacity = 16;
        const int workerCount = 64;
        MqttZeroBoundedObjectPool<object> pool = new(capacity);
        using Barrier barrier = new(workerCount + 1);
        ConcurrentQueue<Exception> failures = new();
        Thread[] workers = Enumerable.Range(0, workerCount)
            .Select(_ => new Thread(() =>
            {
                try
                {
                    barrier.SignalAndWait(
                        TestContext.Current.CancellationToken);
                    pool.Return(new object());
                }
                catch (Exception exception)
                {
                    failures.Enqueue(exception);
                }
            }))
            .ToArray();

        foreach (Thread worker in workers)
        {
            worker.Start();
        }

        barrier.SignalAndWait(TestContext.Current.CancellationToken);
        foreach (Thread worker in workers)
        {
            worker.Join();
        }

        Assert.Empty(failures);
        Assert.Equal(capacity, pool.Count);
    }
}
