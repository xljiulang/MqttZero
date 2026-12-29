using MqttZero.Protocol;
using System.Reflection;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientStabilityContractTests
{
    [Fact]
    public void ClientUsesMessageHandlerAndMinimalContexts()
    {
        Type assemblyAnchor = typeof(IMqttZeroClient);
        Assembly assembly = assemblyAnchor.Assembly;

        Assert.Null(assembly.GetType(
            "MqttZero.Client.IMqttZeroClientHandler",
            throwOnError: false));
        Assert.NotNull(assembly.GetType(
            "MqttZero.Client.IMqttZeroClientMessageHandler",
            throwOnError: false));

        AssertContextProperties(
            typeof(MqttZeroClientMessageContext),
            ("Client", typeof(IMqttZeroClient)),
            ("Duplicate", typeof(bool)),
            ("Payload", typeof(System.Buffers.ReadOnlySequence<byte>)),
            ("Properties", typeof(MqttZero.Protocol.MqttPublishProperties)),
            ("QualityOfServiceLevel", typeof(MqttZero.Protocol.MqttQualityOfServiceLevel)),
            ("ReceivedAt", typeof(DateTimeOffset)),
            ("Retain", typeof(bool)),
            ("SubscriptionIdentifiers", typeof(IReadOnlyList<uint>)),
            ("Topic", typeof(string)));
        AssertContextProperties(
            typeof(MqttZeroClientConnectedContext),
            ("Client", typeof(IMqttZeroClient)),
            ("Endpoint", typeof(Uri)),
            ("ProtocolVersion", typeof(MqttZero.Protocol.MqttProtocolVersion)),
            ("SessionPresent", typeof(bool)));
        AssertContextProperties(
            typeof(MqttZeroClientDisconnectedContext),
            ("Client", typeof(IMqttZeroClient)),
            ("Endpoint", typeof(Uri)),
            ("Exception", typeof(Exception)),
            ("ProtocolVersion", typeof(MqttZero.Protocol.MqttProtocolVersion)),
            ("SessionPresent", typeof(bool)),
            ("WasGraceful", typeof(bool)));
    }

    [Fact]
    public void ClientOptionsUseEndpointAndNotEndPoint()
    {
        Assert.NotNull(typeof(MqttZeroClientOptions).GetProperty("Endpoint"));
        Assert.Null(typeof(MqttZeroClientOptions).GetProperty("EndPoint"));
    }

    [Fact]
    public void PublicClientAsyncMethodsRequireCancellationTokens()
    {
        Type[] publicTypes = typeof(IMqttZeroClient).Assembly
            .GetExportedTypes();
        MethodInfo[] asyncMethods = publicTypes
            .SelectMany(static type => type.GetMethods(
                BindingFlags.Public |
                BindingFlags.Instance |
                BindingFlags.Static |
                BindingFlags.DeclaredOnly))
            .Where(static method =>
                IsTaskLike(method.ReturnType) &&
                method.Name != nameof(IAsyncDisposable.DisposeAsync))
            .ToArray();

        Assert.NotEmpty(asyncMethods);
        foreach (MethodInfo method in asyncMethods)
        {
            Assert.True(
                method.GetParameters().Any(
                    static parameter =>
                        parameter.ParameterType == typeof(CancellationToken)),
                $"{method.DeclaringType?.FullName}.{method.Name} " +
                    "must accept a CancellationToken.");
        }
    }

    [Fact]
    public void ClientExposesPingAndFullConnectResult()
    {
        MethodInfo connect = typeof(IMqttZeroClient)
            .GetMethod(nameof(IMqttZeroClient.ConnectAsync))!;
        AssertGenericTaskOf(
            connect.ReturnType,
            typeof(MqttZeroClientConnectResult));

        MethodInfo ping = typeof(IMqttZeroClient)
            .GetMethod("PingAsync") ??
            throw new InvalidOperationException(
                "IMqttZeroClient must expose PingAsync.");
        Assert.Equal(typeof(ValueTask), ping.ReturnType);
        Assert.Contains(
            ping.GetParameters(),
            static parameter =>
                parameter.ParameterType == typeof(CancellationToken));

        AssertContextProperties(
            typeof(MqttZeroClientConnectResult),
            ("AssignedClientIdentifier", typeof(string)),
            ("AuthenticationData", typeof(ReadOnlyMemory<byte>?)),
            ("AuthenticationMethod", typeof(string)),
            ("MaximumPacketSize", typeof(uint)),
            ("MaximumQoS", typeof(MqttQualityOfServiceLevel)),
            ("ReceiveMaximum", typeof(ushort)),
            ("ReasonString", typeof(string)),
            ("ResponseInformation", typeof(string)),
            ("RetainAvailable", typeof(bool)),
            ("ServerKeepAlive", typeof(ushort?)),
            ("ServerReference", typeof(string)),
            ("SessionExpiryInterval", typeof(uint?)),
            ("SessionPresent", typeof(bool)),
            ("SharedSubscriptionAvailable", typeof(bool)),
            ("SubscriptionIdentifiersAvailable", typeof(bool)),
            ("TopicAliasMaximum", typeof(ushort)),
            ("UserProperties", typeof(IReadOnlyList<MqttUserProperty>)),
            ("WildcardSubscriptionAvailable", typeof(bool)));
    }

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
    public void ClientRemovesPublishInterceptorApi()
    {
        Assembly assembly = typeof(IMqttZeroClient).Assembly;

        Assert.Null(assembly.GetType(
            "MqttZero.Client.Interceptors.IMqttZeroClientPublishInterceptor",
            throwOnError: false));
        Assert.Null(assembly.GetType(
            "MqttZero.Client.Interceptors.MqttZeroClientPublishContext",
            throwOnError: false));
        Assert.Null(assembly.GetType(
            "MqttZero.Client.Interceptors.MqttZeroClientInterceptionResult",
            throwOnError: false));
        Assert.DoesNotContain(
            typeof(MqttZeroClientBuilderExtensions).GetMethods(
                BindingFlags.Public | BindingFlags.Static),
            static method => method.Name == "AddPublishInterceptor");
    }

    [Fact]
    public void UnsubscribeReturnsPerFilterResults()
    {
        MethodInfo method = typeof(IMqttZeroClient)
            .GetMethod(nameof(IMqttZeroClient.UnsubscribeAsync))!;

        AssertGenericTaskOf(
            method.ReturnType,
            typeof(IReadOnlyList<MqttZeroUnsubscriptionResult>));
    }

    private static void AssertGenericTaskOf(Type actual, Type expected)
    {
        Assert.True(actual.IsGenericType);
        Assert.Equal(typeof(ValueTask<>), actual.GetGenericTypeDefinition());
        Assert.Equal(expected, actual.GetGenericArguments()[0]);
    }

    private static void AssertContextProperties(
        Type contextType,
        params (string Name, Type Type)[] expected)
    {
        PropertyInfo[] properties = contextType
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .OrderBy(static property => property.Name, StringComparer.Ordinal)
            .ToArray();
        (string Name, Type Type)[] sortedExpected = expected
            .OrderBy(static property => property.Name, StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(
            sortedExpected.Select(static property => property.Name),
            properties.Select(static property => property.Name));
        for (int index = 0; index < sortedExpected.Length; index++)
        {
            Assert.Equal(sortedExpected[index].Type, properties[index].PropertyType);
        }
    }

    private static bool IsTaskLike(Type type)
    {
        return type == typeof(Task) ||
            (type.IsGenericType &&
                type.GetGenericTypeDefinition() == typeof(Task<>)) ||
            type == typeof(ValueTask) ||
            (type.IsGenericType &&
                type.GetGenericTypeDefinition() == typeof(ValueTask<>));
    }
}
