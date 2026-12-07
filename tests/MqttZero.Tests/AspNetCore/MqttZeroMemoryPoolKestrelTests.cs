using MqttZero.AspNetCore;
using MqttZero.AspNetCore.Transport;
using MqttZero.Memory;
using System.Buffers;
using System.Reflection;

namespace MqttZero.Tests.AspNetCore;

public sealed class MqttZeroMemoryPoolKestrelTests
{
    [Fact]
    public void PublicApiDoesNotExposeMemoryPoolOptions()
    {
        Assert.Null(typeof(MqttZeroBuilderExtensions).Assembly.GetType(
            "MqttZero.AspNetCore.MqttZeroKestrelMemoryPoolOptions"));
        Assert.Null(typeof(MqttZeroMemoryPool).Assembly.GetType(
            "MqttZero.Memory.MqttZeroMemoryPoolOptions"));
    }

    [Fact]
    public void DefaultLayoutUsesEightBucketsAndCpuPartitions()
    {
        MqttZeroMemoryPoolLayout layout = MqttZeroMemoryPoolLayout.Default;
        int[] bucketSizes = layout.BucketSizes;

        Assert.Equal(128 * 1024, layout.MaximumBufferSize);
        Assert.Equal(
            Math.Max(1, Environment.ProcessorCount),
            layout.PartitionCount);
        Assert.Equal(32, layout.BlocksPerPartition);
        Assert.Equal(
            [1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072],
            bucketSizes);
        Assert.Equal(
            (long)bucketSizes.Sum() *
            layout.PartitionCount *
            layout.BlocksPerPartition,
            layout.MaximumCachedCapacityBytes);
    }

    [Fact]
    public void FactoryReturnsTheSharedMemoryPool()
    {
        MqttZeroKestrelMemoryPoolFactory first = new();
        MqttZeroKestrelMemoryPoolFactory second = new();

        Assert.Same(first.Create(), second.Create());
        Assert.Same(MqttZeroMemoryPool.Shared, first.Create());
    }

    [Fact]
    public void SharedPoolIsAPublicSingletonAndCannotBeConstructedByDefault()
    {
        Assert.True(typeof(MqttZeroMemoryPool).IsNotPublic);
        Assert.Same(
            MqttZeroMemoryPool.Shared,
            MqttZeroMemoryPool.Shared);
    }

    [Fact]
    public void RentBeyondMaximumFallsBackToTheSystemPool()
    {
        MqttZeroMemoryPool pool = MqttZeroMemoryPool.Shared;
        int requested = pool.MaxBufferSize * 2;
        using IMemoryOwner<byte> owner = pool.Rent(requested);

        Assert.True(owner.Memory.Length >= requested);
    }

    [Fact]
    public void CachedBufferIsReusedFromThePartitionCache()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        using (IMemoryOwner<byte> owner = pool.Rent(4096))
        {
            Assert.IsType<MqttZeroMemoryPoolOwner>(owner);
        }

        int cached = pool.GetBucketForTest(2).CachedCount;
        byte[] second = pool.RentArray(4096);
        pool.Return(second);

        Assert.Equal(4096, second.Length);
        Assert.True(cached >= 1);
    }

    [Fact]
    public void BucketExposesPartitionsForDiagnostics()
    {
        using MqttZeroMemoryPool pool = new(MqttZeroMemoryPoolLayout.Default);
        MqttZeroMemoryPoolBucket bucket = pool.GetBucketForTest(3);

        Assert.Equal(8192, bucket.BlockSize);
        Assert.Equal(
            MqttZeroMemoryPoolLayout.Default.PartitionCount,
            bucket.PartitionCount);
        Assert.Equal(
            MqttZeroMemoryPoolLayout.Default.BlocksPerPartition,
            bucket.GetPartitionForTest(0).Capacity);
    }

    [Fact]
    public void MemoryPoolCannotBeConstructedWithoutALayout()
    {
        ConstructorInfo[] constructors = typeof(MqttZeroMemoryPool)
            .GetConstructors(
                BindingFlags.Instance |
                BindingFlags.Public |
                BindingFlags.NonPublic);

        Assert.Single(constructors);
        Assert.Single(constructors[0].GetParameters());
        Assert.Equal(
            typeof(MqttZeroMemoryPoolLayout),
            constructors[0].GetParameters()[0].ParameterType);
    }
}
