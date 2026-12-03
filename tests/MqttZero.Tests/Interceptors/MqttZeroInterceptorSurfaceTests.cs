using MqttZero.AspNetCore;
using MqttZero.Server.Interceptors;
using System.Reflection;

namespace MqttZero.Tests.Interceptors;

public sealed class MqttZeroInterceptorSurfaceTests
{
    [Fact]
    public void ServerDoesNotExposeUnsubscribeInterceptor()
    {
        Assembly assembly = typeof(IMqttZeroConnectionInterceptor).Assembly;

        Assert.Null(assembly.GetType(
            "MqttZero.Server.Interceptors.IMqttZeroUnsubscribeInterceptor",
            throwOnError: false));
        Assert.Null(assembly.GetType(
            "MqttZero.Server.Interceptors.MqttZeroUnsubscribeContext",
            throwOnError: false));
        Assert.DoesNotContain(
            typeof(MqttZeroBuilderExtensions).GetMethods(
                BindingFlags.Public | BindingFlags.Static),
            static method => method.Name == "AddUnsubscribeInterceptor");
    }
}
