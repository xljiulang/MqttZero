using MqttZero.AspNetCore;
using MqttZero.AspNetCore.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using System.Buffers;
using System.Reflection;
using System.Runtime.InteropServices;

namespace MqttZero.Tests.AspNetCore;

[Collection(MqttZeroKestrelBufferPoolTestGroup.Name)]
public sealed class MqttZeroKestrelBufferPoolTests
{
    [Fact]
    public void OptionsExposeOnlyMaxBufferSizeBytes()
    {
        MqttZeroKestrelMemoryPoolOptions options = new();

        Assert.Equal(64 * 1024, options.MaxBufferSizeBytes);
        Assert.Null(typeof(MqttZeroKestrelMemoryPoolOptions).GetProperty(
            "BlockSizeBytes",
            BindingFlags.Public | BindingFlags.Instance));
        Assert.Null(typeof(MqttZeroKestrelMemoryPoolOptions).GetProperty(
            "MaxCachedBlockCount",
            BindingFlags.Public | BindingFlags.Instance));
        Assert.Null(typeof(MqttZeroKestrelMemoryPoolOptions).GetProperty(
            "MaxBlockSizeBytes",
            BindingFlags.Public | BindingFlags.Instance));
        Assert.Null(typeof(MqttZeroKestrelMemoryPoolOptions).GetProperty(
            "MaxCachedBytes",
            BindingFlags.Public | BindingFlags.Instance));
    }

    [Theory]
    [InlineData(1000, 1024)]
    [InlineData(1024, 1024)]
    [InlineData(1025, 2048)]
    [InlineData(65536, 65536)]
    [InlineData(2 * 1024 * 1024, 2 * 1024 * 1024)]
    public void MaxBufferSizeIsRoundedToPowerOfTwo(
        int requested,
        int expected)
    {
        MqttZeroKestrelPoolLayout layout =
            MqttZeroKestrelPoolLayout.Create(requested);

        Assert.Equal(expected, layout.MaxBufferSize);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    [InlineData(2 * 1024 * 1024 + 1)]
    public void InvalidMaxBufferSizeIsRejected(int requested)
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => MqttZeroKestrelPoolLayout.Create(requested));
    }

    [Fact]
    public void DefaultLayoutUsesCpuPartitionsAndSevenBuckets()
    {
        MqttZeroKestrelPoolLayout layout =
            MqttZeroKestrelPoolLayout.Create(64 * 1024);

        Assert.Equal(64 * 1024, layout.MaxBufferSize);
        Assert.Equal(Math.Max(1, Environment.ProcessorCount), layout.PartitionCount);
        Assert.Equal(
            [1024, 2048, 4096, 8192, 16384, 32768, 65536],
            layout.BucketSizes);
        Assert.Equal(
            (long)layout.BucketSizes.Sum() *
            layout.PartitionCount *
            MqttZeroKestrelPoolLayout.BlocksPerPartition,
            layout.MaximumCachedCapacityBytes);
    }

    [Fact]
    public void TwoMiBLayoutCreatesTwelveBuckets()
    {
        MqttZeroKestrelPoolLayout layout =
            MqttZeroKestrelPoolLayout.Create(2 * 1024 * 1024);

        Assert.Equal(12, layout.BucketSizes.Length);
        Assert.Equal(2 * 1024 * 1024, layout.BucketSizes[^1]);
        Assert.Equal(
            layout.BucketSizes.Length - 1,
            MqttZeroKestrelPoolLayout.GetBucketIndex(
                2 * 1024 * 1024));
    }

    [Fact]
    public void BuilderConfiguresMaxBufferSizeBytes()
    {
        ServiceCollection services = new();
        services.AddMqttZero()
            .ConfigureKestrelMemoryPool(options =>
                options.MaxBufferSizeBytes = 8 * 1024);
        using ServiceProvider provider = services.BuildServiceProvider();

        MqttZeroKestrelMemoryPoolOptions options = provider
            .GetRequiredService<IOptions<
                MqttZeroKestrelMemoryPoolOptions>>()
            .Value;

        Assert.Equal(8 * 1024, options.MaxBufferSizeBytes);
    }

    [Fact]
    public void FactoryReusesTheProcessWidePoolForTheSameConfiguration()
    {
        MqttZeroKestrelMemoryPoolFactory first = CreateFactory();
        MqttZeroKestrelMemoryPoolFactory second = CreateFactory();

        Assert.Same(first.BufferPool, second.BufferPool);
        Assert.Equal(64 * 1024, first.MaxBufferSize);
        Assert.Equal(Math.Max(1, Environment.ProcessorCount), first.PartitionCount);
    }

    [Fact]
    public void DifferentConfigurationCannotCreateASecondPool()
    {
        _ = CreateFactory();

        Assert.Throws<InvalidOperationException>(
            () => new MqttZeroKestrelMemoryPoolFactory(
                Options.Create(new MqttZeroKestrelMemoryPoolOptions
                {
                    MaxBufferSizeBytes = 16 * 1024
                })));
    }

    [Fact]
    public void EquivalentNormalizedConfigurationReusesThePool()
    {
        MqttZeroKestrelMemoryPoolFactory first =
            new(Options.Create(new MqttZeroKestrelMemoryPoolOptions
            {
                MaxBufferSizeBytes = 65535
            }));
        MqttZeroKestrelMemoryPoolFactory second =
            new(Options.Create(new MqttZeroKestrelMemoryPoolOptions
            {
                MaxBufferSizeBytes = 65536
            }));

        Assert.Same(first.BufferPool, second.BufferPool);
        Assert.Equal(64 * 1024, first.MaxBufferSize);
    }

    [Fact]
    public void AppContextSwitchCanDisableTheSharedFactory()
    {
        AppContext.SetSwitch(
            MqttZeroKestrelMemoryPoolFactory.AppContextSwitchName,
            false);
        try
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Services.AddMqttZero();
            using WebApplication app = builder.Build();
            IMemoryPoolFactory<byte> factory = app.Services
                .GetRequiredService<IMemoryPoolFactory<byte>>();

            Assert.IsNotType<MqttZeroKestrelMemoryPoolFactory>(factory);
        }
        finally
        {
            AppContext.SetSwitch(
                MqttZeroKestrelMemoryPoolFactory.AppContextSwitchName,
                true);
        }
    }

    [Fact]
    public void DependencyInjectionRegistersOneSingletonFactory()
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Services.AddMqttZero();

        ServiceDescriptor descriptor = Assert.Single(
            builder.Services,
            static service =>
                service.ServiceType ==
                typeof(MqttZeroKestrelMemoryPoolFactory));
        Assert.Equal(ServiceLifetime.Singleton, descriptor.Lifetime);

        using WebApplication app = builder.Build();
        MqttZeroKestrelMemoryPoolFactory factory = app.Services
            .GetRequiredService<MqttZeroKestrelMemoryPoolFactory>();
        IMemoryPoolFactory<byte> registered = app.Services
            .GetRequiredService<IMemoryPoolFactory<byte>>();

        Assert.Same(factory, registered);
    }

    [Fact]
    public void WrappersShareBuffersButReturnIndependentOwners()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> firstPool = factory.Create();
        using MemoryPool<byte> secondPool = factory.Create();
        IMemoryOwner<byte> firstOwner = firstPool.Rent(8192);
        IMemoryOwner<byte> secondOwner = secondPool.Rent(8192);
        byte[] firstBuffer = GetBuffer(firstOwner);
        byte[] secondBuffer = GetBuffer(secondOwner);

        Assert.NotSame(firstOwner, secondOwner);

        firstOwner.Dispose();
        secondOwner.Dispose();
        using IMemoryOwner<byte> firstReused = firstPool.Rent(8192);
        using IMemoryOwner<byte> secondReused = secondPool.Rent(8192);

        Assert.NotSame(firstOwner, firstReused);
        Assert.NotSame(secondOwner, secondReused);
        Assert.NotSame(firstReused, secondReused);
        Assert.Same(firstBuffer, GetBuffer(firstReused));
        Assert.Same(secondBuffer, GetBuffer(secondReused));
    }

    [Fact]
    public void EachBucketHasOnePartitionPerCpuAndFixedSlots()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MqttZeroKestrelBlockBufferPool buffers = factory.BufferPool;

        Assert.Equal(
            factory.PartitionCount,
            Environment.ProcessorCount == 0
                ? 1
                : Environment.ProcessorCount);
        for (int bucketIndex = 0;
            bucketIndex < buffers.BucketCount;
            bucketIndex++)
        {
            MqttZeroKestrelBlockBufferBucket bucket =
                buffers.GetBucketForTest(bucketIndex);
            Assert.Equal(factory.PartitionCount, bucket.PartitionCount);
            for (int partitionIndex = 0;
                partitionIndex < bucket.PartitionCount;
                partitionIndex++)
            {
                MqttZeroKestrelBlockPartition partition =
                    bucket.GetPartitionForTest(partitionIndex);
                Assert.Equal(
                    MqttZeroKestrelPoolLayout.BlocksPerPartition,
                    partition.Capacity);
            }

            Assert.Equal(
                factory.PartitionCount *
                MqttZeroKestrelPoolLayout.BlocksPerPartition,
                bucket.Capacity);
        }
    }

    [Theory]
    [InlineData(-1, 64 * 1024)]
    [InlineData(0, 1024)]
    [InlineData(1, 1024)]
    [InlineData(8192, 8192)]
    [InlineData(8193, 16384)]
    [InlineData(65536, 65536)]
    [InlineData(65537, 65537)]
    public void RentUsesExpectedBucketOrFallback(int requested, int minimum)
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> pool = factory.Create();
        using IMemoryOwner<byte> owner = pool.Rent(requested);

        Assert.True(owner.Memory.Length >= minimum);
        Assert.Equal(64 * 1024, pool.MaxBufferSize);
    }

    [Fact]
    public void ExhaustedBucketUsesSharedFallback()
    {
        RunOnFreshThread(() =>
        {
            MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
            using MemoryPool<byte> pool = factory.Create();
            MqttZeroKestrelBlockBufferBucket bucket =
                factory.BufferPool.GetBucketForTest(0);
            List<IMemoryOwner<byte>> owners = [];
            bool sawFallback = false;

            for (int index = 0; index <= bucket.Capacity; index++)
            {
                IMemoryOwner<byte> owner = pool.Rent(1024);
                owners.Add(owner);
                if (((MqttZeroKestrelBlockOwner)owner).IsFallbackForTest)
                {
                    sawFallback = true;
                    break;
                }
            }

            Assert.True(sawFallback);
            Assert.True(bucket.OwnedCount <= bucket.Capacity);
            foreach (IMemoryOwner<byte> owner in owners)
            {
                owner.Dispose();
            }
        });
    }

    [Fact]
    public void ThreadCacheReusesReturnedBuffer()
    {
        RunOnFreshThread(() =>
        {
            MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
            using MemoryPool<byte> pool = factory.Create();
            IMemoryOwner<byte> first = pool.Rent(8192);
            byte[] firstBuffer = GetBuffer(first);
            first.Dispose();

            using IMemoryOwner<byte> second = pool.Rent(8192);

            Assert.Same(firstBuffer, GetBuffer(second));
        });
    }

    [Fact]
    public void ConcurrentRentAndReturnDoNotExceedOwnership()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MqttZeroKestrelBlockBufferBucket bucket =
            factory.BufferPool.GetBucketForTest(3);
        using MemoryPool<byte> pool = factory.Create();

        Parallel.For(0, 4096, _ =>
        {
            using IMemoryOwner<byte> owner = pool.Rent(8192);
        });

        Assert.True(bucket.OwnedCount <= bucket.Capacity);
    }

    [Fact]
    public void ConcurrentOwnerDisposeReturnsOwnerOnlyOnce()
    {
        const int WorkerCount = 16;
        const int Attempts = 64;
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MqttZeroKestrelBlockOwnerPool ownerPool = new(factory.BufferPool);

        for (int attempt = 0; attempt < Attempts; attempt++)
        {
            MqttZeroKestrelBlockOwner owner = ownerPool.Rent(8192);
            using Barrier startBarrier = new(WorkerCount);
            using Barrier disposedBarrier = new(WorkerCount);
            MqttZeroKestrelBlockOwner?[] rented =
                new MqttZeroKestrelBlockOwner?[WorkerCount];
            Exception?[] errors = new Exception?[WorkerCount];
            Thread[] workers = new Thread[WorkerCount];
            for (int index = 0; index < workers.Length; index++)
            {
                int workerIndex = index;
                workers[index] = new Thread(() =>
                {
                    try
                    {
                        startBarrier.SignalAndWait();
                        try
                        {
                            owner.Dispose();
                        }
                        catch (Exception exception)
                        {
                            errors[workerIndex] = exception;
                        }
                        finally
                        {
                            disposedBarrier.SignalAndWait();
                        }

                        if (errors[workerIndex] == null)
                        {
                            rented[workerIndex] = ownerPool.Rent(8192);
                        }
                    }
                    catch (Exception exception)
                    {
                        errors[workerIndex] = exception;
                    }
                });
                workers[index].Start();
            }

            foreach (Thread worker in workers)
            {
                worker.Join();
            }

            Assert.All(errors, Assert.Null);
            byte[][] buffers = rented
                .Select(static value =>
                    GetBuffer(Assert.IsType<MqttZeroKestrelBlockOwner>(value)))
                .ToArray();
            Assert.Equal(
                WorkerCount,
                buffers.Distinct(ReferenceEqualityComparer.Instance).Count());
            foreach (MqttZeroKestrelBlockOwner? value in rented)
            {
                value!.Dispose();
            }

            owner.Dispose();
        }
    }

    [Fact]
    public void StaleOwnerDisposeCannotReturnReusedBuffer()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MqttZeroKestrelBlockOwnerPool ownerPool = new(factory.BufferPool);
        MqttZeroKestrelBlockOwner staleOwner = ownerPool.Rent(8192);
        byte[] staleBuffer = GetBuffer(staleOwner);
        staleOwner.Dispose();

        MqttZeroKestrelBlockOwner activeOwner = ownerPool.Rent(8192);
        Assert.Same(staleBuffer, GetBuffer(activeOwner));
        staleOwner.Dispose();
        MqttZeroKestrelBlockOwner thirdOwner = ownerPool.Rent(8192);

        Assert.NotSame(GetBuffer(activeOwner), GetBuffer(thirdOwner));
        activeOwner.Dispose();
        thirdOwner.Dispose();
    }

    [Fact]
    public void RentAndReturnOnlyAllocateTheOwnerAfterWarmup()
    {
        RunOnFreshThread(() =>
        {
            MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
            using MemoryPool<byte> pool = factory.Create();
            using (pool.Rent(8192))
            {
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int index = 0; index < 1000; index++)
            {
                using IMemoryOwner<byte> owner = pool.Rent(8192);
            }

            long allocated =
                GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.InRange(allocated, 0, 64 * 1000);
        });
    }

    [Fact]
    public void WrapperDisposeRejectsNewRentAndAllowsLateOwnerReturn()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MemoryPool<byte> pool = factory.Create();
        IMemoryOwner<byte> owner = pool.Rent(8192);

        pool.Dispose();

        Assert.Throws<ObjectDisposedException>(() => pool.Rent(8192));
        owner.Dispose();
    }

    [Fact]
    public void LateReturnAfterOwnerPoolStopDoesNotThrow()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MqttZeroKestrelBlockOwnerPool ownerPool = new(factory.BufferPool);
        MqttZeroKestrelBlockOwner owner = ownerPool.Rent(8192);

        ownerPool.Stop();
        owner.Dispose();
    }

    private static MqttZeroKestrelMemoryPoolFactory CreateFactory()
    {
        return new MqttZeroKestrelMemoryPoolFactory(
            Options.Create(new MqttZeroKestrelMemoryPoolOptions()));
    }

    private static byte[] GetBuffer(IMemoryOwner<byte> owner)
    {
        Assert.True(
            MemoryMarshal.TryGetArray<byte>(
                owner.Memory,
                out ArraySegment<byte> segment));
        return segment.Array!;
    }

    private static void RunOnFreshThread(Action action)
    {
        Exception? failure = null;
        Thread thread = new(() =>
        {
            try
            {
                action();
            }
            catch (Exception exception)
            {
                failure = exception;
            }
        });
        thread.Start();
        thread.Join();
        if (failure != null)
        {
            throw new InvalidOperationException(
                "Fresh-thread pool test failed.",
                failure);
        }
    }
}
