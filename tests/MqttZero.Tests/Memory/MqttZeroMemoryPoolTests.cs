using MqttZero.Memory;
using System.Buffers;

namespace MqttZero.Tests.Memory;

public sealed class MqttZeroMemoryPoolTests
{
    [Fact]
    public void RentAndReturnReusesBucketedBufferWithoutAllocation()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        byte[] warmup = pool.RentArray(8192);
        pool.Return(warmup);

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1000; index++)
        {
            byte[] buffer = pool.RentArray(8192);
            pool.Return(buffer);
        }

        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0, allocated);
    }

    [Fact]
    public void SnapshotSeparatesRentedAndCachedBytes()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        byte[] buffer = pool.RentArray(8192);
        MqttZeroMemoryPoolSnapshot rented = pool.GetSnapshot();

        Assert.Equal(8192, rented.RentedBytes);
        Assert.Equal(0, rented.CachedBytes);
        Assert.Equal(8192, rented.CommittedBytes);

        pool.Return(buffer);
        MqttZeroMemoryPoolSnapshot cached = pool.GetSnapshot();

        Assert.Equal(0, cached.RentedBytes);
        Assert.Equal(8192, cached.CachedBytes);
        Assert.Equal(8192, cached.CommittedBytes);
        Assert.Equal(
            cached.RentedBytes + cached.CachedBytes,
            cached.CommittedBytes);
    }

    [Fact]
    public void TryRentNeverFailsWhenCachesAreFull()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        int capacity = pool.GetBucketForTest(3).Capacity;
        byte[][] buffers = new byte[capacity + 16][];
        for (int index = 0; index < buffers.Length; index++)
        {
            Assert.True(pool.TryRent(8192, out buffers[index]));
            Assert.Equal(8192, buffers[index].Length);
        }

        for (int index = 0; index < buffers.Length; index++)
        {
            pool.Return(buffers[index]);
        }

        Assert.Equal(0, pool.GetSnapshot().RentedBytes);
    }

    [Fact]
    public void RequestBeyondMaximumFallsBackToSharedPool()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        int requested = pool.MaxBufferSize * 2;
        using IMemoryOwner<byte> owner = pool.Rent(requested);

        Assert.True(owner.Memory.Length >= requested);
        Assert.Equal(0, pool.GetSnapshot().RentedBytes);
    }

    [Fact]
    public void ArrayRentBeyondMaximumUsesTheSharedPoolAndStaysUncounted()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        int requested = pool.MaxBufferSize * 2;

        byte[] buffer = pool.RentArray(requested);

        Assert.True(buffer.Length >= requested);
        Assert.Equal(0, pool.GetSnapshot().CommittedBytes);

        pool.Return(buffer);
        Assert.Equal(0, pool.GetSnapshot().CommittedBytes);
    }

    [Fact]
    public void ReturnEmptyBufferIsSafe()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);

        pool.Return([]);

        Assert.Equal(0, pool.GetSnapshot().CommittedBytes);
    }

    [Fact]
    public async Task ConcurrentRentAndReturnKeepSnapshotInvariant()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        Task[] workers = new Task[4];
        for (int worker = 0; worker < workers.Length; worker++)
        {
            workers[worker] = Task.Run(() =>
            {
                for (int index = 0; index < 500; index++)
                {
                    byte[] buffer = pool.RentArray(4096);
                    pool.Return(buffer);
                }
            }, cancellationToken);
        }

        await Task.WhenAll(workers).WaitAsync(cancellationToken);

        MqttZeroMemoryPoolSnapshot snapshot = pool.GetSnapshot();
        Assert.Equal(0, snapshot.RentedBytes);
        Assert.Equal(
            snapshot.RentedBytes + snapshot.CachedBytes,
            snapshot.CommittedBytes);
    }
}
