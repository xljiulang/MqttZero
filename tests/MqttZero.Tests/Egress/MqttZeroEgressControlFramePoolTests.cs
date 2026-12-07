using MqttZero.Memory;
using MqttZero.Server.Egress;
using System.Collections.Concurrent;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Egress;

public sealed class MqttZeroEgressControlFramePoolTests
{
    [Fact]
    public void FramePoolCapsRetainedFrames()
    {
        using MqttZeroMemoryPool buffers = new(MqttZeroMemoryPoolLayout.Default);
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
        using MqttZeroMemoryPool buffers = new(MqttZeroMemoryPoolLayout.Default);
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

    [Fact(Timeout = 10_000)]
    public void ConcurrentReleaseAndDisposeLeaveNoRetainedFrames()
    {
        const int frameCount = 64;
        using MqttZeroMemoryPool buffers = new(MqttZeroMemoryPoolLayout.Default);
        MqttZeroEgressControlFramePool pool = new(buffers);
        MqttZeroEgressControlFrame[] frames =
            Enumerable.Range(0, frameCount)
                .Select(_ => pool.Rent(1))
                .ToArray();
        using Barrier barrier = new(frameCount + 2);
        ConcurrentQueue<Exception> failures = new();
        Thread[] workers = frames
            .Select(frame => new Thread(() =>
            {
                try
                {
                    barrier.SignalAndWait(
                        TestContext.Current.CancellationToken);
                    frame.Release();
                }
                catch (Exception exception)
                {
                    failures.Enqueue(exception);
                }
            }))
            .ToArray();
        Thread disposing = new(() =>
        {
            try
            {
                barrier.SignalAndWait(
                    TestContext.Current.CancellationToken);
                pool.Dispose();
            }
            catch (Exception exception)
            {
                failures.Enqueue(exception);
            }
        });

        foreach (Thread worker in workers)
        {
            worker.Start();
        }

        disposing.Start();
        barrier.SignalAndWait(TestContext.Current.CancellationToken);
        foreach (Thread worker in workers)
        {
            worker.Join();
        }

        disposing.Join();
        Assert.Empty(failures);
        Assert.Equal(0, pool.RetainedCount);
        Assert.Equal(0, buffers.RentedBytes);
    }
}
