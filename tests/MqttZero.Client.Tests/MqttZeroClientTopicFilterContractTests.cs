using MqttZero.Protocol;
using System.Reflection;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientTopicFilterContractTests
{
    [Fact]
    public void ClientSubscriptionApisUseTheStrongType()
    {
        Assert.Equal(
            typeof(MqttZeroTopicFilter),
            typeof(MqttZeroClientSubscription)
                .GetProperty(nameof(MqttZeroClientSubscription.TopicFilter))!
                .PropertyType);
        Assert.Equal(
            typeof(MqttZeroTopicFilter),
            typeof(MqttZeroClientSubscribeReason)
                .GetProperty(nameof(MqttZeroClientSubscribeReason.TopicFilter))!
                .PropertyType);
        AssertUnsubscribeUsesStrongType(
            typeof(IMqttZeroClient)
                .GetMethod(nameof(IMqttZeroClient.UnsubscribeAsync))!);
    }

    private static void AssertUnsubscribeUsesStrongType(MethodInfo method)
    {
        Type parameterType = method.GetParameters()[0].ParameterType;

        Assert.True(parameterType.IsGenericType);
        Assert.Equal(typeof(IReadOnlyList<>), parameterType.GetGenericTypeDefinition());
        Assert.Equal(typeof(MqttZeroTopicFilter), parameterType.GetGenericArguments()[0]);
    }
}
