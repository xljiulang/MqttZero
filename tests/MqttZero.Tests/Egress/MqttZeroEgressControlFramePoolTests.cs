using MqttZero.Server.Egress;
using System.Collections.Concurrent;

namespace MqttZero.Tests.Egress;

public sealed class MqttZeroEgressControlFramePoolTests
{
    [Fact]
    public void FramePoolCapsRetainedFrames()
    {
        using MqttZeroEgressControlFramePool pool = new();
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
        using MqttZeroEgressControlFramePool pool = new();
        MqttZeroEgressControlFrame frame = pool.Rent(4);
        frame.SetQos1PubAckTiming(10, 20);
        frame.MarkQos1PubAckSubmitted(30);
        pool.Return(frame);

        MqttZeroEgressControlFrame reused = pool.Rent(4);

        Assert.Equal(0, reused.Qos1PublishReceivedTimestampTicks);
        Assert.Equal(0, reused.Qos1InboundQueuedTimestampTicks);
        Assert.Equal(0, reused.Qos1PubAckQueuedTimestampTicks);
    }

    [Fact]
    public void ReusedFrameResetsWriterAndKeepsCapacity()
    {
        using MqttZeroEgressControlFramePool pool = new();
        MqttZeroEgressControlFrame frame = pool.Rent(4096);
        Span<byte> span = frame.Writer.GetSpan(4096);
        span[0] = 7;
        frame.Writer.Advance(4);
        pool.Return(frame);

        MqttZeroEgressControlFrame reused = pool.Rent(4);

        Assert.Equal(0, reused.EncodedLength);
        Span<byte> reusedSpan = reused.Writer.GetSpan(4096);
        Assert.True(reusedSpan.Length >= 4096);
        reusedSpan[0] = 9;
        reused.Writer.Advance(1);
        Assert.Equal(9, reused.EncodedMemory.Span[0]);
    }

    [Fact(Timeout = 10_000)]
    public void ConcurrentReleaseAndDisposeLeaveNoRetainedFrames()
    {
        const int frameCount = 64;
        MqttZeroEgressControlFramePool pool = new();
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
    }
}
