using MqttZero.AspNetCore;
using MqttZero.AspNetCore.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using System.Buffers;
using System.Reflection;
using System.Runtime.InteropServices;

namespace MqttZero.Tests.AspNetCore;

[Collection(MqttZeroKestrelBufferPoolTestGroup.Name)]
public sealed class MqttZeroKestrelBufferPoolTests
{
    [Fact]
    public void PublicApiDoesNotExposeKestrelPoolOptions()
    {
        Assert.Null(typeof(MqttZeroBuilderExtensions).Assembly.GetType(
            "MqttZero.AspNetCore.MqttZeroKestrelMemoryPoolOptions"));
        Assert.Null(typeof(MqttZeroBuilderExtensions).Assembly.GetType(
            "MqttZero.AspNetCore.Transport.MqttZeroKestrelPoolHolder"));
        Assert.DoesNotContain(
            typeof(MqttZeroBuilderExtensions).GetMethods(
                BindingFlags.Public | BindingFlags.Static),
            static method =>
                method.Name == "ConfigureKestrelMemoryPool");
        Assert.Null(typeof(MqttZeroKestrelMemoryPoolFactory).GetField(
            "AppContextSwitchName",
            BindingFlags.Public | BindingFlags.Static));
    }

    [Fact]
    public void FixedSizeMapAndLayoutUseEightBucketsAndCpuPartitions()
    {
        int[] bucketSizes = MqttZeroKestrelBlockSizeMap.BucketSizes.ToArray();

        Assert.Equal(
            128 * 1024,
            MqttZeroKestrelBlockSizeMap.MaximumBufferSize);
        Assert.Equal(
            Math.Max(1, Environment.ProcessorCount),
            MqttZeroKestrelPoolLayout.PartitionCount);
        Assert.Equal(
            [1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072],
            bucketSizes);
        Assert.Equal(
            (long)bucketSizes.Sum() *
            MqttZeroKestrelPoolLayout.PartitionCount *
            MqttZeroKestrelPoolLayout.BlocksPerPartition,
            MqttZeroKestrelPoolLayout.MaximumCachedCapacityBytes);
    }

    [Fact]
    public void FactoryReturnsTheSharedMemoryPool()
    {
        MqttZeroKestrelMemoryPoolFactory first = CreateFactory();
        MqttZeroKestrelMemoryPoolFactory second = CreateFactory();
        MemoryPool<byte> firstPool = first.Create();
        MemoryPool<byte> secondPool = second.Create();

        Assert.Same(firstPool, secondPool);
        Assert.Same(MqttZeroKestrelBlockMemoryPool.Shared, firstPool);
    }

    [Fact]
    public void SharedBlockPoolCannotBeConstructedExternally()
    {
        ConstructorInfo? blockPoolConstructor =
            typeof(MqttZeroKestrelBlockBufferPool).GetConstructor(
                BindingFlags.Instance |
                BindingFlags.Public |
                BindingFlags.NonPublic,
                binder: null,
                Type.EmptyTypes,
                modifiers: null);
        ConstructorInfo? memoryPoolConstructor =
            typeof(MqttZeroKestrelBlockMemoryPool).GetConstructor(
                BindingFlags.Instance |
                BindingFlags.Public |
                BindingFlags.NonPublic,
                binder: null,
                Type.EmptyTypes,
                modifiers: null);

        Assert.NotNull(blockPoolConstructor);
        Assert.True(blockPoolConstructor.IsPrivate);
        Assert.NotNull(memoryPoolConstructor);
        Assert.True(memoryPoolConstructor.IsPrivate);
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
    public void SharedMemoryPoolReusesBuffersButReturnsIndependentOwners()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MemoryPool<byte> firstPool = factory.Create();
        MemoryPool<byte> secondPool = factory.Create();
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
        MqttZeroKestrelBlockBufferPool buffers =
            MqttZeroKestrelBlockBufferPool.Shared;

        Assert.Equal(
            MqttZeroKestrelPoolLayout.PartitionCount,
            Environment.ProcessorCount == 0
                ? 1
                : Environment.ProcessorCount);
        for (int bucketIndex = 0;
            bucketIndex < MqttZeroKestrelBlockSizeMap.BucketSizes.Length;
            bucketIndex++)
        {
            MqttZeroKestrelBlockBufferBucket bucket =
                buffers.GetBucketForTest(bucketIndex);
            Assert.Equal(
                MqttZeroKestrelPoolLayout.PartitionCount,
                bucket.PartitionCount);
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
                MqttZeroKestrelPoolLayout.PartitionCount *
                MqttZeroKestrelPoolLayout.BlocksPerPartition,
                bucket.Capacity);
        }
    }

    [Theory]
    [InlineData(-1, 128 * 1024)]
    [InlineData(0, 1024)]
    [InlineData(1, 1024)]
    [InlineData(8192, 8192)]
    [InlineData(8193, 16384)]
    [InlineData(65536, 65536)]
    [InlineData(65537, 128 * 1024)]
    [InlineData(131072, 128 * 1024)]
    [InlineData(131073, 131073)]
    public void RentUsesExpectedBucketOrFallback(int requested, int minimum)
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MemoryPool<byte> pool = factory.Create();
        using IMemoryOwner<byte> owner = pool.Rent(requested);

        Assert.True(owner.Memory.Length >= minimum);
        Assert.Equal(128 * 1024, pool.MaxBufferSize);
    }

    [Fact]
    public void BucketRentUsesBlockOwnerAndFallbackUsesSystemOwner()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MemoryPool<byte> pool = factory.Create();

        using IMemoryOwner<byte> bucketOwner = pool.Rent(128 * 1024);
        using IMemoryOwner<byte> fallbackOwner = pool.Rent(
            (128 * 1024) + 1);

        Assert.IsType<MqttZeroKestrelBlockOwner>(bucketOwner);
        Assert.IsNotType<MqttZeroKestrelBlockOwner>(fallbackOwner);
    }

    [Fact]
    public void ExhaustedBucketUsesSharedFallback()
    {
        RunOnFreshThread(() =>
        {
            MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
            MemoryPool<byte> pool = factory.Create();
            MqttZeroKestrelBlockBufferBucket bucket =
                MqttZeroKestrelBlockBufferPool.Shared
                    .GetBucketForTest(0);
            List<IMemoryOwner<byte>> owners = [];
            bool sawFallback = false;

            for (int index = 0; index <= bucket.Capacity; index++)
            {
                IMemoryOwner<byte> owner = pool.Rent(1024);
                owners.Add(owner);
                if (owner is not MqttZeroKestrelBlockOwner)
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
            MemoryPool<byte> pool = factory.Create();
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
            MqttZeroKestrelBlockBufferPool.Shared
                .GetBucketForTest(3);
        MemoryPool<byte> pool = factory.Create();

        Parallel.For(0, 4096, _ =>
        {
            using IMemoryOwner<byte> owner = pool.Rent(8192);
        });

        Assert.True(bucket.OwnedCount <= bucket.Capacity);
    }

    [Fact]
    public void DuplicateOwnerDisposeReturnsBufferOnlyOnce()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MemoryPool<byte> pool = factory.Create();
        MqttZeroKestrelBlockOwner owner =
            Assert.IsType<MqttZeroKestrelBlockOwner>(pool.Rent(8192));
        byte[] buffer = GetBuffer(owner);

        owner.Dispose();
        owner.Dispose();

        using IMemoryOwner<byte> reused = pool.Rent(8192);
        Assert.Same(buffer, GetBuffer(reused));
    }

    [Fact]
    public void StaleOwnerDisposeCannotReturnReusedBuffer()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MemoryPool<byte> pool = factory.Create();
        MqttZeroKestrelBlockOwner staleOwner =
            Assert.IsType<MqttZeroKestrelBlockOwner>(pool.Rent(8192));
        byte[] staleBuffer = GetBuffer(staleOwner);
        staleOwner.Dispose();

        MqttZeroKestrelBlockOwner activeOwner =
            Assert.IsType<MqttZeroKestrelBlockOwner>(pool.Rent(8192));
        Assert.Same(staleBuffer, GetBuffer(activeOwner));
        staleOwner.Dispose();
        MqttZeroKestrelBlockOwner thirdOwner =
            Assert.IsType<MqttZeroKestrelBlockOwner>(pool.Rent(8192));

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
            MemoryPool<byte> pool = factory.Create();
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
            Assert.InRange(allocated, 0, 24 * 1000);
        });
    }

    [Fact]
    public void SharedMemoryPoolDisposeDoesNotInvalidateRent()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        MemoryPool<byte> pool = factory.Create();
        IMemoryOwner<byte> lateOwner = pool.Rent(8192);

        pool.Dispose();

        using IMemoryOwner<byte> nextOwner = pool.Rent(8192);
        Assert.True(nextOwner.Memory.Length >= 8192);
        lateOwner.Dispose();
    }

    private static MqttZeroKestrelMemoryPoolFactory CreateFactory()
    {
        return new MqttZeroKestrelMemoryPoolFactory();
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
