using Microsoft.Extensions.DependencyInjection;
using System.Reflection;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientFactoryContractTests
{
    [Fact]
    public void FactoryOnlyCreatesNamedOptionsClients()
    {
        string[] methods = typeof(IMqttZeroClientFactory)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Select(static method => method.Name)
            .Order(StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(["CreateClient", "CreateClient"], methods);
        Assert.Null(typeof(IMqttZeroClientFactory).GetProperty("ClientNames"));
        Assert.Null(typeof(IMqttZeroClientFactory).GetProperty("HasDefaultClient"));
        Assert.False(typeof(IAsyncDisposable).IsAssignableFrom(
            typeof(IMqttZeroClientFactory)));
    }

    [Fact]
    public void BuilderExposesOnlyRegistrationNameAndServices()
    {
        PropertyInfo[] properties = typeof(IMqttZeroClientBuilder)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .OrderBy(static property => property.Name, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(["Name", "Services"], properties.Select(
            static property => property.Name));
        Assert.Equal(typeof(string), properties[0].PropertyType);
        Assert.Equal(typeof(IServiceCollection), properties[1].PropertyType);
        Assert.DoesNotContain(
            typeof(IMqttZeroClientBuilder).GetMethods(
                BindingFlags.Public | BindingFlags.Instance |
                BindingFlags.DeclaredOnly),
            static method => !method.IsSpecialName);
    }

    [Fact]
    public void HostLifecycleContractsAreNotPartOfClientOptions()
    {
        Assert.Null(typeof(MqttZeroClientOptions).GetProperty("ConnectOnStart"));
        Assert.Null(typeof(MqttZeroClientOptions).Assembly.GetType(
            "MqttZero.Client.MqttZeroClientHealthChecksBuilderExtensions",
            throwOnError: false));
        Assert.Null(typeof(MqttZeroClientOptions).Assembly.GetType(
            "MqttZero.Client.MqttZeroClientHealthCheck",
            throwOnError: false));
        Assert.Null(typeof(MqttZeroClientOptions).Assembly.GetType(
            "MqttZero.Client.MqttZeroClientHostedService",
            throwOnError: false));
    }

    [Fact]
    public void TopicAliasCapacityIsInternal()
    {
        Assert.Null(typeof(MqttZeroClientOptions).GetProperty(
            nameof(MqttZeroClientOptions.TopicAliasMaximum),
            BindingFlags.Public | BindingFlags.Instance));
        Assert.NotNull(typeof(MqttZeroClientOptions).GetProperty(
            nameof(MqttZeroClientOptions.TopicAliasMaximum),
            BindingFlags.NonPublic | BindingFlags.Instance));
    }

    [Fact]
    public void RegistrationUsesNamedOptionsWithoutKeyedServices()
    {
        ServiceCollection services = new();
        IMqttZeroClientBuilder builder = services.AddMqttZeroClient(
            "edge",
            options => options.ProtocolVersion = MqttZero.Protocol.MqttProtocolVersion.V500);

        Assert.Same(services, builder.Services);
        Assert.DoesNotContain(services, static descriptor => descriptor.IsKeyedService);
    }

    [Fact]
    public void ClientConstructorConsumesOptionsDirectly()
    {
        Type clientType = typeof(IMqttZeroClient).Assembly.GetType(
            "MqttZero.Client.MqttZeroClient",
            throwOnError: true)!;
        ConstructorInfo constructor = Assert.Single(
            clientType.GetConstructors(
                BindingFlags.Instance | BindingFlags.NonPublic));

        Assert.Contains(
            constructor.GetParameters(),
            static parameter =>
                parameter.ParameterType == typeof(MqttZeroClientOptions));
        Assert.DoesNotContain(
            constructor.GetParameters(),
            static parameter => parameter.ParameterType.IsGenericType &&
                parameter.ParameterType.GetGenericTypeDefinition() ==
                    typeof(Microsoft.Extensions.Options.IOptions<>));
    }
}
