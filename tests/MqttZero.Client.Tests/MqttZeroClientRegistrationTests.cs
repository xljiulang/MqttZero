using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Tests.Support;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientRegistrationTests
{
    [Fact]
    public async Task CreatesANewClientForEveryCall()
    {
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();

        await using IMqttZeroClient first = factory.CreateClient("edge");
        await using IMqttZeroClient second = factory.CreateClient("edge");

        Assert.NotSame(first, second);
        Assert.Equal("edge", first.Name);
        Assert.Equal("edge", second.Name);
        Assert.Equal(MqttZeroClientState.Stopped, first.State);
        Assert.Equal(MqttZeroClientState.Stopped, second.State);
    }

    [Fact]
    public async Task CreatesTheDefaultClientFromDefaultNamedOptions()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient(options =>
        {
            options.EndPoint = new Uri("mqtt://127.0.0.1:1883");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.Reconnect.Enabled = false;
        });
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();

        await using IMqttZeroClient client = factory.CreateClient();

        Assert.Equal(string.Empty, client.Name);
    }

    [Fact]
    public async Task UnknownNamedOptionsFailValidation()
    {
        await using ServiceProvider provider = ClientTestHost.Build(
            1883,
            MqttProtocolVersion.V500);
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();

        Assert.Throws<ArgumentException>(
            () => factory.CreateClient("missing"));
    }

    [Fact]
    public async Task InvalidOptionsFailWhenTheClientIsCreated()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient("edge", options =>
        {
            options.ProtocolVersion = MqttProtocolVersion.V500;
        });
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();

        Assert.Throws<ArgumentException>(() => factory.CreateClient("edge"));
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
    public async Task RepeatedRegistrationMergesTheNamedOptions()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroClient("edge", options =>
        {
            options.EndPoint = new Uri("mqtt://127.0.0.1:1883");
            options.ProtocolVersion = MqttProtocolVersion.V500;
            options.Reconnect.Enabled = false;
        });
        services.AddMqttZeroClient("edge", options =>
        {
            options.ClientId = "configured-twice";
        });
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();

        await using IMqttZeroClient first = factory.CreateClient("edge");
        await using IMqttZeroClient second = factory.CreateClient("edge");

        Assert.NotSame(first, second);
        Assert.Equal("configured-twice", first.ClientId);
        Assert.Equal("configured-twice", second.ClientId);
    }
}
