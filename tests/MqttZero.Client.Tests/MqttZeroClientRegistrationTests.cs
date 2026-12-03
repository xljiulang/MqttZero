using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Client.DependencyInjection;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientRegistrationTests
{
    [Fact]
    public void ResolvesTheSameInstancePerKey()
    {
        using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        IMqttZeroClient first = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        IMqttZeroClient second = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        Assert.Same(first, second);
        Assert.Equal("edge", first.Name);
    }

    [Fact]
    public void ResolvesTheDefaultClientWithoutAKey()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient(options =>
        {
            options.EndPoint = new Uri("mqtt://127.0.0.1:1883");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
            options.Reconnect.Enabled = false;
        });
        using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClient client = provider.GetRequiredService<IMqttZeroClient>();
        Assert.Equal(string.Empty, client.Name);
    }

    [Fact]
    public void ThrowsForUnknownClientNames()
    {
        using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        Assert.Throws<InvalidOperationException>(
            () => provider.GetRequiredKeyedService<IMqttZeroClient>("missing"));
    }

    [Fact]
    public void InvalidOptionsFailWhenTheClientIsResolved()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient("edge", options =>
        {
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
        });
        using ServiceProvider provider = services.BuildServiceProvider();
        Assert.Throws<ArgumentException>(
            () => provider.GetRequiredKeyedService<IMqttZeroClient>("edge"));
    }

    [Fact]
    public void HandlersAreRegisteredAsKeyedScopedServices()
    {
        using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        using IServiceScope scope = provider.CreateScope();
        SinkHandler first = scope.ServiceProvider.GetRequiredKeyedService<SinkHandler>("edge");
        SinkHandler second = scope.ServiceProvider.GetRequiredKeyedService<SinkHandler>("edge");
        Assert.Same(first, second);
        using IServiceScope otherScope = provider.CreateScope();
        SinkHandler other =
            otherScope.ServiceProvider.GetRequiredKeyedService<SinkHandler>("edge");
        Assert.NotSame(first, other);
    }

    [Fact]
    public void RepeatedRegistrationIsIdempotent()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient("edge", options =>
        {
            options.EndPoint = new Uri("mqtt://127.0.0.1:1883");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
            options.Reconnect.Enabled = false;
        });
        services.AddMqttZeroClient("edge", options =>
        {
            options.ClientId = "configured-twice";
        });
        using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClient first = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        IMqttZeroClient second = provider.GetRequiredKeyedService<IMqttZeroClient>("edge");
        Assert.Same(first, second);
        Assert.Equal("configured-twice", first.ClientId);
    }
}
