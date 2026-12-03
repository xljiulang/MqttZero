using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientRegistrationTests
{
    [Fact]
    public async Task ReturnsTheSameInstancePerName()
    {
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        IMqttZeroClient first = factory.GetClient("edge");
        IMqttZeroClient second = factory.GetClient("edge");
        Assert.Same(first, second);
        Assert.Equal("edge", first.Name);
        Assert.Contains("edge", factory.ClientNames);
        Assert.False(factory.HasDefaultClient);
    }

    [Fact]
    public async Task ResolvesTheDefaultClientAsTheInterface()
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
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        Assert.True(factory.HasDefaultClient);
        IMqttZeroClient client = provider.GetRequiredService<IMqttZeroClient>();
        Assert.Equal(string.Empty, client.Name);
        Assert.Same(client, factory.GetClient());
        Assert.True(factory.TryGetClient(out IMqttZeroClient? resolved));
        Assert.Same(client, resolved);
    }

    [Fact]
    public async Task ThrowsForUnknownClientNames()
    {
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        Assert.Throws<InvalidOperationException>(
            () => factory.GetClient("missing"));
        Assert.False(factory.TryGetClient("missing", out IMqttZeroClient? client));
        Assert.Null(client);
    }

    [Fact]
    public async Task InvalidOptionsFailWhenTheClientIsResolved()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient("edge", options =>
        {
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.ConnectOnStart = false;
        });
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        Assert.Throws<ArgumentException>(() => factory.GetClient("edge"));
    }

    [Fact]
    public async Task HandlersAreRegisteredAsScopedServices()
    {
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        using IServiceScope scope = provider.CreateScope();
        SinkHandler first = scope.ServiceProvider.GetRequiredService<SinkHandler>();
        SinkHandler second = scope.ServiceProvider.GetRequiredService<SinkHandler>();
        Assert.Same(first, second);
        using IServiceScope otherScope = provider.CreateScope();
        SinkHandler other = otherScope.ServiceProvider.GetRequiredService<SinkHandler>();
        Assert.NotSame(first, other);
    }

    [Fact]
    public async Task RepeatedRegistrationMergesTheConfiguration()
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
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        IMqttZeroClient first = factory.GetClient("edge");
        IMqttZeroClient second = factory.GetClient("edge");
        Assert.Same(first, second);
        Assert.Equal("configured-twice", first.ClientId);
    }
}
