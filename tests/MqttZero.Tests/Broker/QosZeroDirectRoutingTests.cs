using MqttZero.Server;

namespace MqttZero.Tests.Broker;

public sealed class QosZeroDirectRoutingTests
{
    [Fact]
    public void DirectRouteIsAllowedWhenNothingIsPending()
    {
        Assert.True(MqttZeroQosZeroRoutingPolicy.CanRoute(
            pendingPublishCount: 0,
            retainFlag: false,
            anyStoreEnabled: false,
            anyExtensionRegistered: false));
    }

    [Fact]
    public void DeferredPublishBlocksTheDirectRoute()
    {
        Assert.False(MqttZeroQosZeroRoutingPolicy.CanRoute(
            pendingPublishCount: 1,
            retainFlag: false,
            anyStoreEnabled: false,
            anyExtensionRegistered: false));
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public void RetainStoresAndExtensionsBlockTheDirectRoute(
        bool retainFlag,
        bool anyStoreEnabled,
        bool anyExtensionRegistered)
    {
        Assert.False(MqttZeroQosZeroRoutingPolicy.CanRoute(
            pendingPublishCount: 0,
            retainFlag,
            anyStoreEnabled,
            anyExtensionRegistered));
    }
}
