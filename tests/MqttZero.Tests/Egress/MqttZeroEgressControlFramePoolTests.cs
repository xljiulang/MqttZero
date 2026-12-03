using MqttZero.Memory;
using MqttZero.Server.Egress;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Egress;

public sealed class MqttZeroEgressControlFramePoolTests
{
    [Fact]
    public void FramePoolCapsRetainedFrames()
    {
        using MqttZeroBufferPool buffers = new(1024 * 1024);
        using MqttZeroEgressControlFramePool pool = new(buffers);
        MqttZeroEgressControlFrame[] frames =
            Enumerable.Range(0, 65)
                .Select(_ => pool.Rent(1))
                .ToArray();

        for (int index = 0; index < frames.Length; index++)
        {
            pool.Return(frames[index]);
        }

        Assert.Equal(64, pool.RetainedCount);
    }

    [Fact]
    public void ReusedFrameClearsQos1PubAckTiming()
    {
        using MqttZeroBufferPool buffers = new(1024 * 1024);
        using MqttZeroEgressControlFramePool pool = new(buffers);
        MqttZeroEgressControlFrame frame = pool.Rent(4);
        frame.SetQos1PubAckTiming(10, 20);
        frame.MarkQos1PubAckSubmitted(30);
        pool.Return(frame);

        MqttZeroEgressControlFrame reused = pool.Rent(4);

        Assert.Equal(0, reused.Qos1PublishReceivedTimestampTicks);
        Assert.Equal(0, reused.Qos1InboundQueuedTimestampTicks);
        Assert.Equal(0, reused.Qos1PubAckQueuedTimestampTicks);
    }
}
