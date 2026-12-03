using MqttZero.Protocol;
using System.Reflection;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientStabilityContractTests
{
    [Fact]
    public void ClientUsesConnectionObserverInsteadOfConnectionInterceptor()
    {
        Type assemblyAnchor = typeof(IMqttZeroClient);

        Assert.NotNull(assemblyAnchor.Assembly.GetType(
            "MqttZero.Client.IMqttZeroClientConnectionObserver",
            throwOnError: false));
        Assert.NotNull(assemblyAnchor.Assembly.GetType(
            "MqttZero.Client.MqttZeroClientConnectedContext",
            throwOnError: false));
        Assert.NotNull(assemblyAnchor.Assembly.GetType(
            "MqttZero.Client.MqttZeroClientDisconnectedContext",
            throwOnError: false));
        Assert.Equal(
            typeof(IMqttZeroClient),
            typeof(MqttZeroClientConnectedContext)
                .GetProperty("Client")!
                .PropertyType);
        Assert.Equal(
            typeof(IMqttZeroClient),
            typeof(MqttZeroClientDisconnectedContext)
                .GetProperty("Client")!
                .PropertyType);
        Assert.Null(assemblyAnchor.Assembly.GetType(
            "MqttZero.Client.Interceptors.IMqttZeroClientConnectionInterceptor",
            throwOnError: false));
        Assert.DoesNotContain(
            typeof(MqttZeroClientBuilderExtensions).GetMethods(
                BindingFlags.Public | BindingFlags.Static),
            static method => method.Name == "AddConnectionInterceptor");
        Assert.Contains(
            typeof(MqttZeroClientBuilderExtensions).GetMethods(
                BindingFlags.Public | BindingFlags.Static),
            static method => method.Name == "AddConnectionObserver");
    }

    [Fact]
    public void ClientRemovesAutomaticReconnectApi()
    {
        Assert.Null(typeof(MqttZeroClientOptions).GetProperty("Reconnect"));
        Assert.DoesNotContain(
            Enum.GetNames<MqttZeroClientState>(),
            static name => name == "Reconnecting");
        Assert.Null(typeof(MqttZeroClientOptions).Assembly.GetType(
            "MqttZero.Client.MqttZeroClientReconnectOptions",
            throwOnError: false));
    }

    [Fact]
    public void UnsubscribeReturnsPerFilterResults()
    {
        MethodInfo method = typeof(IMqttZeroClient)
            .GetMethod(nameof(IMqttZeroClient.UnsubscribeAsync))!;

        AssertGenericTaskOf(
            method.ReturnType,
            typeof(IReadOnlyList<MqttZeroClientUnsubscribeResult>));
    }

    private static void AssertGenericTaskOf(Type actual, Type expected)
    {
        Assert.True(actual.IsGenericType);
        Assert.Equal(typeof(ValueTask<>), actual.GetGenericTypeDefinition());
        Assert.Equal(expected, actual.GetGenericArguments()[0]);
    }

}
