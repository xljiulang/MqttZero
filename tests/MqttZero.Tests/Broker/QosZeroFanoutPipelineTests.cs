using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server;
using MqttZero.Server.Routing;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using System.Buffers;
using System.Text;

using MqttZero.Server.Memory;
using System.Collections.Concurrent;

namespace MqttZero.Tests.Broker;

public sealed class QosZeroFanoutPipelineTests
{
    [Fact(Timeout = 30_000)]
    public async Task QosZeroPublishesPipelineWithoutReorderingTargetShard()
    {
        await using MqttZeroShardSet shards = new(
            2,
            16,
            ArrayPool<byte>.Shared);
        MqttZeroRouteEpoch epoch = MqttZeroRouteEpoch.Empty.Add(
            new MqttZeroSessionState("receiver", 100, 1),
            new MqttZeroSubscription(
                Encoding.UTF8.GetBytes("pipeline/#"),
                MqttQualityOfServiceLevel.AtMostOnce,
                false,
                false,
                null));
        using MqttZeroRoutePlanBufferPool buffers = new(2);
        MqttZeroSharedGroupCursors cursors = new();
        TaskCompletionSource firstDeliveryStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseFirstDelivery = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource allDelivered = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        List<byte> deliveredPayloads = [];
        object deliveredGate = new();
        MqttZeroFanoutDispatcher dispatcher = new(
            shards,
            async (_, lease, _, _) =>
            {
                byte payload = lease.Payload.Span[0];
                bool blockFirst = false;
                lock (deliveredGate)
                {
                    deliveredPayloads.Add(payload);
                    if (deliveredPayloads.Count == 1)
                    {
                        blockFirst = true;
                    }

                    if (deliveredPayloads.Count == 3)
                    {
                        allDelivered.TrySetResult();
                    }
                }

                if (blockFirst)
                {
                    firstDeliveryStarted.TrySetResult();
                    await releaseFirstDelivery.Task.ConfigureAwait(false);
                }
            },
            _ => { });
        List<MqttZeroMessageLease> leases = [];

        try
        {
            for (byte payload = 0; payload < 3; payload++)
            {
                MqttZeroRoutePlanBuffer buffer = buffers.Rent();
                MqttZeroMessageLease lease = CreateLease(payload);
                leases.Add(lease);
                MqttZeroRoutePlan plan = MqttZeroRoutePlanner.Plan(
                    epoch,
                    "pipeline/topic"u8,
                    null,
                    2,
                    buffer);
                await dispatcher.DispatchQosZeroAsync(
                    plan,
                    buffer,
                    lease,
                    null,
                    0,
                    buffers.ReturnCallback,
                    TestContext.Current.CancellationToken);
                lease.Release();
                leases.Remove(lease);
            }

            await firstDeliveryStarted.Task.WaitAsync(
                TestContext.Current.CancellationToken);
            Assert.Equal(3, buffers.InUseCount);
            releaseFirstDelivery.TrySetResult();
            await allDelivered.Task.WaitAsync(
                TestContext.Current.CancellationToken);
            await WaitUntilAsync(
                () => buffers.AvailableCount == 3,
                TestContext.Current.CancellationToken);
            Assert.Equal([0, 1, 2], deliveredPayloads);
        }
        finally
        {
            releaseFirstDelivery.TrySetResult();
            foreach (MqttZeroMessageLease lease in leases)
            {
                lease.Release();
            }
        }
    }

    [Fact]
    public void BufferPoolReturnsExclusiveBuffers()
    {
        using MqttZeroRoutePlanBufferPool pool = new(4);

        MqttZeroRoutePlanBuffer first = pool.Rent();
        MqttZeroRoutePlanBuffer second = pool.Rent();

        Assert.NotSame(first, second);
        Assert.Equal(2, pool.InUseCount);
        pool.Return(first);
        Assert.Equal(1, pool.InUseCount);
        Assert.Same(first, pool.Rent());
    }

    [Fact]
    public void RepeatedRentAndReturnKeepsRetainedBytesStable()
    {
        using MqttZeroRoutePlanBufferPool pool = new(1);
        MqttZeroRoutePlanBuffer buffer = pool.Rent();
        long estimate = buffer.GetRetainedByteEstimate();
        pool.Return(buffer);

        MqttZeroRoutePlanBufferPoolSnapshot baseline = pool.GetSnapshot();
        Assert.Equal(estimate, baseline.RetainedBytes);
        Assert.Equal(1, baseline.AvailableCount);

        for (int index = 0; index < 1_000; index++)
        {
            buffer = pool.Rent();
            pool.Return(buffer);
        }

        MqttZeroRoutePlanBufferPoolSnapshot snapshot = pool.GetSnapshot();
        Assert.Equal(1, snapshot.AvailableCount);
        Assert.Equal(0, snapshot.InUseCount);
        Assert.Equal(baseline.RetainedBytes, snapshot.RetainedBytes);
    }

    [Fact]
    public void RouteBufferSnapshotSeparatesAvailableAndInUseBuffers()
    {
        using MqttZeroRoutePlanBufferPool pool = new(4);
        MqttZeroRoutePlanBuffer first = pool.Rent();
        MqttZeroRoutePlanBuffer second = pool.Rent();

        MqttZeroRoutePlanBufferPoolSnapshot inUse = pool.GetSnapshot();
        Assert.Equal(2, inUse.InUseCount);
        Assert.Equal(0, inUse.AvailableCount);
        Assert.True(inUse.RetainedBytes > 0);

        pool.Return(first);
        pool.Return(second);
        MqttZeroRoutePlanBufferPoolSnapshot available = pool.GetSnapshot();
        Assert.Equal(0, available.InUseCount);
        Assert.Equal(2, available.AvailableCount);
        Assert.True(available.RetainedBytes >= inUse.RetainedBytes);
    }

    [Fact]
    public void RouteBufferPoolDropsBuffersAboveAvailableCountLimit()
    {
        using MqttZeroRoutePlanBufferPool pool = new(1);
        MqttZeroRoutePlanBuffer[] buffers =
            Enumerable.Range(0, 9)
                .Select(_ => pool.Rent())
                .ToArray();

        for (int index = 0; index < buffers.Length; index++)
        {
            pool.Return(buffers[index]);
        }

        MqttZeroRoutePlanBufferPoolSnapshot snapshot = pool.GetSnapshot();
        Assert.Equal(8, snapshot.AvailableCount);
        Assert.Equal(0, snapshot.InUseCount);
    }

    [Fact(Timeout = 10_000)]
    public void RouteBufferPoolConcurrentReturnsNeverExceedAvailableCountLimit()
    {
        const int workerCount = 64;
        using MqttZeroRoutePlanBufferPool pool = new(1);
        MqttZeroRoutePlanBuffer[] buffers = Enumerable.Range(0, workerCount)
            .Select(_ => pool.Rent())
            .ToArray();
        using Barrier barrier = new(workerCount + 1);
        ConcurrentQueue<Exception> failures = new();
        Thread[] workers = buffers
            .Select(buffer => new Thread(() =>
            {
                try
                {
                    barrier.SignalAndWait(
                        TestContext.Current.CancellationToken);
                    pool.Return(buffer);
                }
                catch (Exception exception)
                {
                    failures.Enqueue(exception);
                }
            }))
            .ToArray();

        foreach (Thread worker in workers)
        {
            worker.Start();
        }

        barrier.SignalAndWait(TestContext.Current.CancellationToken);
        foreach (Thread worker in workers)
        {
            worker.Join();
        }

        MqttZeroRoutePlanBufferPoolSnapshot snapshot = pool.GetSnapshot();
        Assert.Empty(failures);
        Assert.InRange(snapshot.AvailableCount, 0, 8);
        Assert.Equal(0, snapshot.InUseCount);
    }

    [Theory]
    [InlineData(7, 1024, 1024, true)]
    [InlineData(8, 1024, 1024, false)]
    [InlineData(1, 1024, 2048, false)]
    public void RouteBufferPoolRetentionHonorsBothLimits(
        int availableCount,
        long retainedBytes,
        long incomingBytes,
        bool expected)
    {
        bool retain = MqttZeroRoutePlanBufferPool.ShouldRetainBuffer(
            availableCount,
            retainedBytes,
            incomingBytes,
            maximumBufferCount: 8,
            maximumRetainedBytes: 2048);

        Assert.Equal(expected, retain);
    }

    private static MqttZeroMessageLease CreateLease(byte payload)
    {
        return MqttZeroMessageLease.CopyFrom(
            new ReadOnlySequence<byte>("pipeline/topic"u8.ToArray()),
            ReadOnlySequence<byte>.Empty,
            new ReadOnlySequence<byte>([payload]),
            MqttQualityOfServiceLevel.AtMostOnce,
            false,
            null,
            null);
    }

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeout =
            CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(2));
        while (!condition())
        {
            await Task.Delay(
                TimeSpan.FromMilliseconds(1),
                timeout.Token);
        }
    }
}
