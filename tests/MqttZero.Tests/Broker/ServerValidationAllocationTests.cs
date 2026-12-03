using MqttZero.Protocol;
using MqttZero.Server;

namespace MqttZero.Tests.Broker;

public sealed class ServerValidationAllocationTests
{
    [Fact]
    public void PublishPropertyValidationIsAllocationFreeAfterWarmup()
    {
        MqttPublishProperties properties = new()
        {
            ContentType = "application/json",
            ResponseTopic = "responses/device-a",
            UserProperties =
            [
                new MqttUserProperty("trace-id", "4f2c8b"),
                new MqttUserProperty("tenant", "north")
            ]
        };
        for (int index = 0; index < 32; index++)
        {
            MqttZeroServerValidation.ValidatePublishProperties(
                properties,
                "message");
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1_000; index++)
        {
            MqttZeroServerValidation.ValidatePublishProperties(
                properties,
                "message");
        }

        long allocated =
            GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0, allocated);
    }
}
