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
    public void OptionsExposeTheDefaultBlockSizeAndCachedBlockCount()
    {
        MqttZeroKestrelMemoryPoolOptions options = new();

        Assert.Equal(8 * 1024, options.BlockSizeBytes);
        Assert.Equal(4096, options.MaxCachedBlockCount);
    }

    [Fact]
    public void BuilderConfiguresTheCachedBlockCount()
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Services.AddMqttZero()
            .ConfigureKestrelMemoryPool(options =>
                options.MaxCachedBlockCount = 8);
        using WebApplication app = builder.Build();

        MqttZeroKestrelMemoryPoolOptions options = app.Services
            .GetRequiredService<IOptions<
                MqttZeroKestrelMemoryPoolOptions>>()
            .Value;
        MqttZeroKestrelMemoryPoolFactory factory = app.Services
            .GetRequiredService<MqttZeroKestrelMemoryPoolFactory>();

        Assert.Equal(8, options.MaxCachedBlockCount);
        Assert.Equal(8, factory.ArrayCountForTest);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    public void InvalidCachedBlockCountIsRejected(int blockCount)
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new MqttZeroKestrelMemoryPoolFactory(
                Options.Create(new MqttZeroKestrelMemoryPoolOptions
                {
                    MaxCachedBlockCount = blockCount
                })));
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
    public void WrappersShareTheFactoryBufferPool()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> first = factory.Create();
        using MemoryPool<byte> second = factory.Create();
        IMemoryOwner<byte> firstOwner = first.Rent(8192);
        MemoryMarshal.TryGetArray<byte>(
            firstOwner.Memory,
            out ArraySegment<byte> firstSegment);
        firstOwner.Dispose();
        using IMemoryOwner<byte> secondOwner = second.Rent(8192);
        MemoryMarshal.TryGetArray<byte>(
            secondOwner.Memory,
            out ArraySegment<byte> secondSegment);

        Assert.Same(firstSegment.Array, secondSegment.Array);
    }

    [Fact]
    public void WrapperReusesTheSameOwnerObject()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> pool = factory.Create();
        IMemoryOwner<byte> first = pool.Rent(8192);
        first.Dispose();

        using IMemoryOwner<byte> second = pool.Rent(8192);

        Assert.Same(first, second);
    }

    [Fact]
    public void OwnerDisposeIsIdempotent()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> pool = factory.Create();
        IMemoryOwner<byte> owner = pool.Rent(8192);

        owner.Dispose();
        owner.Dispose();
        using IMemoryOwner<byte> reused = pool.Rent(8192);

        Assert.Same(owner, reused);
        Assert.Equal(8192, reused.Memory.Length);
    }

    [Fact]
    public void WrapperOwnerPoolsAreIndependent()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> firstPool = factory.Create();
        using MemoryPool<byte> secondPool = factory.Create();
        IMemoryOwner<byte> firstOwner = firstPool.Rent(8192);
        IMemoryOwner<byte> secondOwner = secondPool.Rent(8192);

        Assert.NotSame(firstOwner, secondOwner);

        firstOwner.Dispose();
        secondOwner.Dispose();
        using IMemoryOwner<byte> firstReused = firstPool.Rent(8192);
        using IMemoryOwner<byte> secondReused = secondPool.Rent(8192);

        Assert.Same(firstOwner, firstReused);
        Assert.Same(secondOwner, secondReused);
        Assert.NotSame(firstReused, secondReused);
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

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(4096)]
    public void BlockCountControlsTheFixedArrayCount(
        int blockCount)
    {
        MqttZeroKestrelMemoryPoolFactory factory = new(
            Options.Create(new MqttZeroKestrelMemoryPoolOptions
            {
                MaxCachedBlockCount = blockCount
            }));

        Assert.Equal(blockCount, factory.ArrayCountForTest);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(8192)]
    [InlineData(8193)]
    [InlineData(65536)]
    [InlineData(1024 * 1024)]
    public void RentSupportsArbitrarySizes(int size)
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> pool = factory.Create();
        using IMemoryOwner<byte> owner = pool.Rent(size);

        int required = size <= 0 ? 8192 : size;
        Assert.Equal(8192, pool.MaxBufferSize);
        Assert.True(owner.Memory.Length >= required);
    }

    [Fact]
    public void ActiveRentalsAreNotLimitedByTheCachedBlockCount()
    {
        MqttZeroKestrelMemoryPoolFactory factory = new(
            Options.Create(new MqttZeroKestrelMemoryPoolOptions
            {
                MaxCachedBlockCount = 1
            }));
        using MemoryPool<byte> pool = factory.Create();
        List<IMemoryOwner<byte>> owners =
            new(Environment.ProcessorCount + 32);

        for (int index = 0; index < Environment.ProcessorCount + 32; index++)
        {
            owners.Add(pool.Rent(8192));
        }

        Assert.All(
            owners,
            static owner => Assert.Equal(8192, owner.Memory.Length));
        foreach (IMemoryOwner<byte> owner in owners)
        {
            owner.Dispose();
        }
    }

    [Fact]
    public void OwnerCanMoveFromFallbackBackToFixedBuffer()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> pool = factory.Create();
        IMemoryOwner<byte> fallback = pool.Rent(64 * 1024);
        fallback.Dispose();

        using IMemoryOwner<byte> fixedOwner = pool.Rent(8192);

        Assert.Same(fallback, fixedOwner);
        Assert.Equal(8192, fixedOwner.Memory.Length);
    }

    [Fact]
    public void OwnerCanMoveFromFixedBufferToFallback()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> pool = factory.Create();
        IMemoryOwner<byte> fixedOwner = pool.Rent(8192);
        fixedOwner.Dispose();

        using IMemoryOwner<byte> fallback = pool.Rent(64 * 1024);

        Assert.Same(fixedOwner, fallback);
        Assert.True(fallback.Memory.Length >= 64 * 1024);
    }

    [Fact]
    public void FixedBufferAndOwnerCachesDoNotGrowPastCapacity()
    {
        RunOnFreshThread(() =>
        {
            MqttZeroKestrelMemoryPoolFactory factory = new(
                Options.Create(new MqttZeroKestrelMemoryPoolOptions
                {
                    MaxCachedBlockCount = 1
                }));
            using MemoryPool<byte> pool = factory.Create();
            IMemoryOwner<byte> first = pool.Rent(8192);
            IMemoryOwner<byte> second = pool.Rent(8192);
            byte[] firstBuffer = GetBuffer(first);
            byte[] secondBuffer = GetBuffer(second);

            first.Dispose();
            second.Dispose();
            using IMemoryOwner<byte> reusedOwner =
                pool.Rent(8192);
            using IMemoryOwner<byte> reusedBuffer =
                pool.Rent(8192);
            using IMemoryOwner<byte> droppedBuffer =
                pool.Rent(8192);

            Assert.Same(first, reusedOwner);
            Assert.Same(firstBuffer, GetBuffer(reusedOwner));
            Assert.Same(secondBuffer, GetBuffer(reusedBuffer));
            Assert.NotSame(secondBuffer, GetBuffer(droppedBuffer));
        });
    }

    [Fact]
    public void RentAndReturnAreAllocationFreeAfterWarmup()
    {
        MqttZeroKestrelMemoryPoolFactory factory = CreateFactory();
        using MemoryPool<byte> pool = factory.Create();
        using (IMemoryOwner<byte> warmup = pool.Rent(8192))
        {
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1000; index++)
        {
            using IMemoryOwner<byte> owner = pool.Rent(8192);
        }

        Assert.Equal(
            0,
            GC.GetAllocatedBytesForCurrentThread() - before);
    }

    [Fact]
    public void OptionsExposeTheDefaultBlockSize()
    {
        MqttZeroKestrelMemoryPoolOptions options = new();

        Assert.Equal(8 * 1024, options.BlockSizeBytes);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(1023)]
    [InlineData(12_000)]
    [InlineData(2 * 1024 * 1024)]
    public void InvalidBlockSizeIsRejected(int blockSize)
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new MqttZeroKestrelMemoryPoolFactory(
                Options.Create(new MqttZeroKestrelMemoryPoolOptions
                {
                    BlockSizeBytes = blockSize
                })));
    }

    [Fact]
    public void CachedCapacityIsDerivedFromTheConfiguredBlockSize()
    {
        MqttZeroKestrelMemoryPoolFactory factory = new(
            Options.Create(new MqttZeroKestrelMemoryPoolOptions
            {
                MaxCachedBlockCount = 2048,
                BlockSizeBytes = 16 * 1024
            }));

        Assert.Equal(2048, factory.ArrayCountForTest);
        Assert.Equal(16 * 1024, factory.BlockSize);
        Assert.Equal(32L * 1024 * 1024, factory.MaxCachedCapacityBytes);
    }

    [Fact]
    public void BlockSizeControlsTheFixedBlockAndFallbackBoundary()
    {
        MqttZeroKestrelMemoryPoolFactory factory = new(
            Options.Create(new MqttZeroKestrelMemoryPoolOptions
            {
                BlockSizeBytes = 16 * 1024
            }));
        using MemoryPool<byte> pool = factory.Create();

        using IMemoryOwner<byte> fixedOwner = pool.Rent(16 * 1024);
        using IMemoryOwner<byte> fallback = pool.Rent(16 * 1024 + 1);

        Assert.Equal(16 * 1024, pool.MaxBufferSize);
        Assert.Equal(16 * 1024, fixedOwner.Memory.Length);
        Assert.True(fallback.Memory.Length > 16 * 1024);
    }

    [Fact]
    public void BuffersFromAnotherBlockSizeAreNotCached()
    {
        RunOnFreshThread(() =>
        {
            MqttZeroKestrelBlockBufferPool pool = new(
                capacity: 4,
                blockSize: 16 * 1024);

            pool.ReturnFixed(new byte[8 * 1024]);

            Assert.Equal(0, pool.CachedBufferCountForTest);
        });
    }

    [Fact]
    public void StopClearsCachedOwnersAndRejectsLateReturns()
    {
        MqttZeroKestrelBlockBufferPool buffers = new(
            capacity: 4,
            blockSize: 8192);
        MqttZeroKestrelBlockOwnerPool pool = new(buffers, capacity: 4);
        MqttZeroKestrelBlockOwner cached = pool.Rent(8192);
        MqttZeroKestrelBlockOwner late = pool.Rent(8192);
        cached.Dispose();

        pool.Stop();
        late.Dispose();

        FieldInfo ownersField = typeof(MqttZeroKestrelBlockOwnerPool)
            .GetField(
                "_owners",
                BindingFlags.Instance | BindingFlags.NonPublic)!;
        Array owners = (Array)ownersField.GetValue(pool)!;
        Assert.All(owners.Cast<object?>(), Assert.Null);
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
