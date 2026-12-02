using MqttZero.AspNetCore;
using MqttZero.AspNetCore.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using System.Buffers;
using System.Runtime.InteropServices;

namespace MqttZero.Tests.AspNetCore;

[Collection(MqttZeroKestrelByteArrayPoolTestGroup.Name)]
public sealed class MqttZeroKestrelByteArrayPoolTests
{
    [Fact]
    public void AddMqttZeroRegistersTheSharedFactoryByDefault()
    {
        AppContext.SetSwitch(
            MqttZeroKestrelMemoryPoolFactory.AppContextSwitchName,
            true);
        try
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Services.AddMqttZero();
            using WebApplication app = builder.Build();

            IMemoryPoolFactory<byte> factory = app.Services
                .GetRequiredService<IMemoryPoolFactory<byte>>();

            MqttZeroKestrelMemoryPoolFactory shared =
                Assert.IsType<MqttZeroKestrelMemoryPoolFactory>(factory);
            using MemoryPool<byte> pool = shared.Create();
            Assert.Equal(8192, pool.MaxBufferSize);
        }
        finally
        {
            AppContext.SetSwitch(
                MqttZeroKestrelMemoryPoolFactory.AppContextSwitchName,
                true);
        }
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

    [Theory]
    [InlineData(4096)]
    [InlineData(8192)]
    public void WrappersShareTheFactoryByteArrayPool(int blockSize)
    {
        using MqttZeroKestrelMemoryPoolFactory factory = new(blockSize);
        using MemoryPool<byte> first = factory.Create();
        using MemoryPool<byte> second = factory.Create();
        IMemoryOwner<byte> firstOwner = first.Rent(blockSize);
        MemoryMarshal.TryGetArray<byte>(
            firstOwner.Memory,
            out ArraySegment<byte> firstSegment);
        firstOwner.Dispose();
        using IMemoryOwner<byte> secondOwner = second.Rent(blockSize);
        MemoryMarshal.TryGetArray<byte>(
            secondOwner.Memory,
            out ArraySegment<byte> secondSegment);

        Assert.Equal(blockSize, first.MaxBufferSize);
        Assert.Equal(blockSize, second.MaxBufferSize);
        Assert.Same(firstSegment.Array, secondSegment.Array);
    }

    [Fact]
    public void ByteArrayPoolIsNotLimited()
    {
        using MqttZeroKestrelMemoryPoolFactory factory = new(4096);
        using MemoryPool<byte> pool = factory.Create();
        IMemoryOwner<byte>[] owners = new IMemoryOwner<byte>[
            Environment.ProcessorCount + 32];
        for (int index = 0; index < owners.Length; index++)
        {
            owners[index] = pool.Rent(4096);
            Assert.True(owners[index].Memory.Length >= 4096);
        }

        foreach (IMemoryOwner<byte> owner in owners)
        {
            owner.Dispose();
        }
    }

    [Fact]
    public void RentAndReturnAreAllocationFreeAfterWarmup()
    {
        using MqttZeroKestrelMemoryPoolFactory factory = new(4096);
        using MemoryPool<byte> pool = factory.Create();
        using (IMemoryOwner<byte> warmup = pool.Rent(4096))
        {
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1000; index++)
        {
            using IMemoryOwner<byte> owner = pool.Rent(4096);
        }

        Assert.Equal(
            0,
            GC.GetAllocatedBytesForCurrentThread() - before);
    }

    [Fact]
    public void DisposeClearsThreadSlotsAndRejectsNewRents()
    {
        MqttZeroKestrelMemoryPoolFactory factory = new(4096);
        MemoryPool<byte> pool = factory.Create();
        using (IMemoryOwner<byte> owner = pool.Rent(4096))
        {
        }

        Assert.True(factory.CachedArrayCountForTest > 0);
        factory.Dispose();
        factory.Dispose();

        Assert.Equal(0, factory.CachedArrayCountForTest);
        Assert.Throws<ObjectDisposedException>(
            () => pool.Rent(4096));
    }
}
