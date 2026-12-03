namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientPublicApiSurfaceTests
{
    [Fact]
    public void ClientImplementationIsInternalAndInterfaceIsPublic()
    {
        Assert.False(typeof(MqttZeroClient).IsPublic);
        Assert.True(typeof(IMqttZeroClient).IsPublic);
        Assert.True(typeof(IMqttZeroClient).IsAssignableFrom(typeof(MqttZeroClient)));
    }
}
