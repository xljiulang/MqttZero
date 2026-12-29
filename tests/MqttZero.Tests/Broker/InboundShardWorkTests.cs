using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using MqttZero.Tests.Support;
using System.Buffers;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Broker;

public sealed class InboundShardWorkTests
{
    [Fact(Timeout = 5_000)]
    public async Task WorkFromOneConnectionRunsInOrderAndReleasesLeases()
    {
        await using MqttZeroShardSet shards = new(
            2,
            8,
            ArrayPool<byte>.Shared);
        MqttZeroEventLoop shard = shards[0];
        List<int> order = [];
        TaskCompletionSource completed = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        for (int index = 1; index <= 3; index++)
        {
            MqttZeroInboundPublishOperation inner = CreateWork(index);
            MqttZeroInboundShardWork work = MqttZeroInboundShardWork.Rent(
                inner,
                (current, _) =>
                {
                    order.Add(current.Lease.PacketIdentifier);
                    if (order.Count == 3)
                    {
                        completed.TrySetResult();
                    }

                    return ValueTask.CompletedTask;
                },
                _ => { });
            await shard.EnqueueAsync(
                work,
                TestContext.Current.CancellationToken);
        }

        await completed.Task.WaitAsync(
            TestContext.Current.CancellationToken);
        await shards.StopAsync();

        Assert.Equal([1, 2, 3], order);
        Assert.Equal(3, shard.GetSnapshot().CompletedCount);
        Assert.Equal(0, shard.GetSnapshot().FailedCount);
    }

    [Fact(Timeout = 5_000)]
    public async Task FailureInvokesCallbackAndReleasesWork()
    {
        await using MqttZeroShardSet shards = new(
            1,
            8,
            ArrayPool<byte>.Shared);
        MqttZeroEventLoop shard = shards[0];
        InvalidOperationException expected = new("failed");
        TaskCompletionSource<Exception> faulted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        MqttZeroInboundShardWork work = MqttZeroInboundShardWork.Rent(
            CreateWork(1),
            (_, _) => throw expected,
            exception => faulted.TrySetResult(exception));

        await shard.EnqueueAsync(
            work,
            TestContext.Current.CancellationToken);

        Assert.Same(
            expected,
            await faulted.Task.WaitAsync(
                TestContext.Current.CancellationToken));
        await shards.StopAsync();
        Assert.Equal(1, shard.GetSnapshot().FailedCount);
    }

    [Fact]
    public void InboundWorkOwnsIndependentLeaseReference()
    {
        TrackingArrayPool pool = new();
        MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
            new ReadOnlySequence<byte>("lease/topic"u8.ToArray()),
            ReadOnlySequence<byte>.Empty,
            new ReadOnlySequence<byte>(new byte[1024]),
            MqttQualityOfServiceLevel.AtLeastOnce,
            false,
            null,
            null,
            pool);
        MqttZeroInboundPublishOperation work =
            MqttZeroInboundPublishOperation.Rent(
            lease,
            new MqttZeroSessionState("sender"),
            null);

        work.Release();

        Assert.True(pool.OutstandingBytes > 0);
        lease.Release();
        Assert.Equal(0, pool.OutstandingBytes);
    }

    private static MqttZeroInboundPublishOperation CreateWork(int packetIdentifier)
    {
        MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
            new ReadOnlySequence<byte>("order/topic"u8.ToArray()),
            ReadOnlySequence<byte>.Empty,
            new ReadOnlySequence<byte>(new byte[8]),
            MqttQualityOfServiceLevel.AtLeastOnce,
            false,
            null,
            null);
        lease.PacketIdentifier = (ushort)packetIdentifier;
        return MqttZeroInboundPublishOperation.Rent(
            lease,
            new MqttZeroSessionState("sender"),
            null);
    }
}
