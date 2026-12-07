using MqttZero.Protocol;

namespace MqttZero.Tests.Protocol;

public sealed class Mqtt5PropertyWriterAllocationTests
{
    [Fact]
    public void PublishPropertyEncodingReusesSharedTopicValidation()
    {
        MqttPublishPacket packet = new()
        {
            Properties = new MqttPublishProperties
            {
                ContentType = "application/json",
                ResponseTopic = "responses/device-a",
                UserProperties =
                [
                    new MqttUserProperty("trace-id", "4f2c8b")
                ]
            }
        };
        MqttZeroScratchWriter writer = new();
        for (int index = 0; index < 32; index++)
        {
            writer.Reset();
            Mqtt5PropertyWriter.WritePublishProperties(packet, writer);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int index = 0; index < 1_000; index++)
        {
            writer.Reset();
            Mqtt5PropertyWriter.WritePublishProperties(packet, writer);
        }

        Assert.Equal(
            0,
            GC.GetAllocatedBytesForCurrentThread() - before);
    }

    [Fact]
    public void PublishPropertyEncodingRejectsInvalidResponseTopic()
    {
        MqttPublishPacket packet = new()
        {
            Properties = new MqttPublishProperties
            {
                ResponseTopic = "responses/+"
            }
        };
        MqttZeroScratchWriter writer = new();

        Assert.Throws<ArgumentException>(
            () => Mqtt5PropertyWriter.WritePublishProperties(
                packet,
                writer));
    }
}
