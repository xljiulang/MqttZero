using MqttZero.Protocol;

namespace MqttZero.Tests.Protocol;

public sealed class PublishValidationAllocationTests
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
            MqttZeroProtocolValidator.ValidatePublishProperties(
                properties,
                "message");
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1_000; index++)
        {
            MqttZeroProtocolValidator.ValidatePublishProperties(
                properties,
                "message");
        }

        long allocated =
            GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0, allocated);
    }
}
