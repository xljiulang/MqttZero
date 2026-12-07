using MqttZero.Server;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Broker;

public sealed class BrokerMemorySnapshotTests
{
    [Fact(Timeout = 5_000)]
    public async Task RunningBrokerReportsOwnedMemoryComponents()
    {
        MqttZeroOptions options = new();
        await using MqttZeroBroker broker = MqttZeroBroker.Create(
            options,
            TimeProvider.System,
            bufferPool: new MqttZero.Memory.MqttZeroMemoryPool(
                MqttZero.Memory.MqttZeroMemoryPoolLayout.Default));
        await broker.StartAsync(TestContext.Current.CancellationToken);

        MqttZeroBrokerMemorySnapshot snapshot =
            broker.GetMemorySnapshotForTest();

        Assert.True(snapshot.BufferRentedBytes >= 0);
        Assert.True(snapshot.BufferCachedBytes >= 0);
        Assert.True(snapshot.BufferCommittedBytes >= 0);
        Assert.Equal(
            snapshot.BufferRentedBytes +
                snapshot.BufferCachedBytes,
            snapshot.BufferCommittedBytes);
        Assert.Equal(0, snapshot.SharedCursorCount);
        Assert.Equal(0, snapshot.RoutePlanRetainedBytes);
        Assert.InRange(
            snapshot.ObjectPools.LeaseCount,
            0,
            MqttZero.Memory.MqttZeroBoundedObjectPool<
                MqttZero.Server.Memory.MqttZeroMessageLease>.DefaultCapacity);
        Assert.InRange(
            snapshot.ObjectPools.QueuedMessageCount,
            0,
            MqttZero.Memory.MqttZeroBoundedObjectPool<
                MqttZero.Server.Sessions.MqttZeroQueuedMessage>.
                DefaultCapacity);
        Assert.InRange(
            snapshot.ObjectPools.AcknowledgementWorkCount,
            0,
            MqttZero.Memory.MqttZeroBoundedObjectPool<
                MqttZero.Server.MqttZeroAcknowledgementWork>.
                DefaultCapacity);
        Assert.InRange(
            snapshot.ObjectPools.AcknowledgementShardWorkCount,
            0,
            MqttZero.Memory.MqttZeroBoundedObjectPool<
                MqttZero.Server.MqttZeroAcknowledgementShardWork>.
                DefaultCapacity);
        Assert.InRange(
            snapshot.ObjectPools.ControlPostWorkCount,
            0,
            MqttZero.Memory.MqttZeroBoundedObjectPool<
                MqttZero.Server.Egress.MqttZeroControlPostWork>.
                DefaultCapacity);
    }
}
