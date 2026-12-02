using MqttZero.AspNetCore;
using MqttZero.AspNetCore.Transport;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.DependencyInjection;
using System.Buffers;

namespace MqttZero.Tests.AspNetCore;

[Collection(MqttZeroKestrelByteArrayPoolTestGroup.Name)]
public sealed class MqttZeroKestrelByteArrayPoolTests
{
    [Fact]
    public void AppContextSwitchRegistersTheExperimentalFactory()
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

            Assert.IsType<MqttZeroKestrelMemoryPoolFactory>(factory);
        }
        finally
        {
            AppContext.SetSwitch(
                MqttZeroKestrelMemoryPoolFactory.AppContextSwitchName,
                false);
        }
    }

    [Fact]
    public void WrappersShareOneBudgetAndFallBack()
    {
        using MqttZeroKestrelMemoryPoolFactory factory = new(4096);
        using MemoryPool<byte> first = factory.Create();
        using MemoryPool<byte> second = factory.Create();
        using IMemoryOwner<byte> firstOwner = first.Rent(4096);
        using IMemoryOwner<byte> secondOwner = second.Rent(4096);

        Assert.Equal(4096, first.MaxBufferSize);
        Assert.Equal(4096, second.MaxBufferSize);
        Assert.True(firstOwner.Memory.Length >= 4096);
        Assert.True(secondOwner.Memory.Length >= 4096);
        Assert.Equal(1, factory.FallbackCount);
    }

    [Fact]
    public void RentAndReturnAreAllocationFreeAfterWarmup()
    {
        using MqttZeroKestrelMemoryPoolFactory factory = new();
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
    public void RepeatedDisposeAndRentAfterDisposeAreSafe()
    {
        MqttZeroKestrelMemoryPoolFactory factory = new();
        MemoryPool<byte> pool = factory.Create();
        using (IMemoryOwner<byte> owner = pool.Rent(4096))
        {
        }

        factory.Dispose();
        factory.Dispose();

        Assert.Throws<ObjectDisposedException>(
            () => pool.Rent(4096));
    }
}
