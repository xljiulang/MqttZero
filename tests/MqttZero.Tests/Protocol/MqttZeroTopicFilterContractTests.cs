using MqttZero.Protocol;
using MqttZero.Server.Clients;
using System.Reflection;
using System.Text.Json.Serialization;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroTopicFilterContractTests
{
    [Fact]
    public void TopicFilterIsAnImmutableParsableStrongType()
    {
        Type type = typeof(MqttZeroTopicFilter);

        Assert.True(type.IsClass);
        Assert.True(type.IsSealed);
        Assert.False(type.IsAbstract);
        Assert.Contains(
            typeof(IParsable<>).MakeGenericType(type),
            type.GetInterfaces());
        Assert.Contains(
            typeof(ISpanParsable<>).MakeGenericType(type),
            type.GetInterfaces());
        Assert.Contains(
            typeof(IEquatable<>).MakeGenericType(type),
            type.GetInterfaces());
        Assert.Contains(
            type.GetMethods(BindingFlags.Public | BindingFlags.Static),
            static method =>
                method.Name == "op_Implicit" &&
                method.ReturnType == typeof(MqttZeroTopicFilter) &&
                method.GetParameters()[0].ParameterType == typeof(string));
        Assert.NotNull(type.GetCustomAttribute<JsonConverterAttribute>());
        Type converter = type.Assembly.GetType(
            "MqttZero.Protocol.MqttZeroTopicFilterJsonConverter",
            throwOnError: true)!;
        Assert.False(converter.IsPublic);
    }

    [Fact]
    public void PublicSubscriptionApisUseTheStrongType()
    {
        Assert.Equal(
            typeof(MqttZeroTopicFilter),
            typeof(MqttZeroSubscribeResult)
                .GetProperty(nameof(MqttZeroSubscribeResult.TopicFilter))!
                .PropertyType);
        Assert.Equal(
            typeof(MqttZeroTopicFilter),
            typeof(MqttZeroUnsubscribeResult)
                .GetProperty(nameof(MqttZeroUnsubscribeResult.TopicFilter))!
                .PropertyType);
        AssertUnsubscribeUsesStrongType(
            typeof(MqttZeroConnectedClient)
                .GetMethod(nameof(MqttZeroConnectedClient.UnsubscribeAsync))!);
    }

    private static void AssertUnsubscribeUsesStrongType(MethodInfo method)
    {
        Type parameterType = method.GetParameters()[0].ParameterType;

        Assert.True(parameterType.IsGenericType);
        Assert.Equal(typeof(IReadOnlyList<>), parameterType.GetGenericTypeDefinition());
        Assert.Equal(typeof(MqttZeroTopicFilter), parameterType.GetGenericArguments()[0]);
    }
}
