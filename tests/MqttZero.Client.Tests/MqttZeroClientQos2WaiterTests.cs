namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientQos2WaiterTests
{
    [Fact]
    public void OldPubRecWaiterCannotTimeoutNewPubCompStage()
    {
        MqttZeroClientSession session = new();
        MqttZeroClientAckWaiter first = session.RentWaiter();
        MqttZeroClientAckWaiter second = session.RentWaiter();
        const ushort packetIdentifier = 7;
        session.Register(new MqttZeroClientInflightPublish
        {
            PacketIdentifier = packetIdentifier,
            Stage = MqttZeroClientInflightStage.AwaitPubRec,
            Waiter = first,
            NextWaiter = second
        });

        Assert.True(session.TryTransitionToPubComp(packetIdentifier, second));
        Assert.False(session.TryTimeout(
            packetIdentifier,
            first,
            first.Version,
            new TimeoutException("old waiter")));
        Assert.True(session.TryTimeout(
            packetIdentifier,
            second,
            second.Version,
            new TimeoutException("current waiter")));
        Assert.Equal(0, session.InflightCount);
    }

    [Fact]
    public void RentPublishReusesReturnedEntryAndResetsState()
    {
        MqttZeroClientSession session = new();
        MqttZeroClientAckWaiter waiter = session.RentWaiter();
        MqttZeroClientInflightPublish entry = session.RentPublish(
            7,
            MqttZeroClientInflightStage.AwaitPubAck,
            waiter);
        session.Register(entry);
        Assert.True(session.TryRemove(7, out MqttZeroClientInflightPublish? removed));
        session.ReturnPublish(removed);

        MqttZeroClientInflightPublish again = session.RentPublish(
            9,
            MqttZeroClientInflightStage.AwaitPubRec,
            waiter);

        Assert.Same(entry, again);
        Assert.Equal((ushort)9, again.PacketIdentifier);
        Assert.Equal(MqttZeroClientInflightStage.AwaitPubRec, again.Stage);
        Assert.Null(again.NextWaiter);
    }

    [Fact]
    public void TimeoutReturnsTheEntryToThePool()
    {
        MqttZeroClientSession session = new();
        MqttZeroClientAckWaiter waiter = session.RentWaiter();
        MqttZeroClientInflightPublish entry = session.RentPublish(
            11,
            MqttZeroClientInflightStage.AwaitPubAck,
            waiter);
        session.Register(entry);

        Assert.True(session.TryTimeout(
            11,
            waiter,
            waiter.Version,
            new TimeoutException("timeout")));

        MqttZeroClientInflightPublish again = session.RentPublish(
            12,
            MqttZeroClientInflightStage.AwaitPubAck,
            waiter);
        Assert.Same(entry, again);
    }

    [Fact]
    public void FailAllReturnsEveryEntryToThePool()
    {
        MqttZeroClientSession session = new();
        MqttZeroClientAckWaiter waiter = session.RentWaiter();
        MqttZeroClientInflightPublish first = session.RentPublish(
            21,
            MqttZeroClientInflightStage.AwaitPubAck,
            waiter);
        MqttZeroClientInflightPublish second = session.RentPublish(
            22,
            MqttZeroClientInflightStage.AwaitPubAck,
            waiter);
        session.Register(first);
        session.Register(second);

        session.FailAll(new InvalidOperationException("failed"));

        MqttZeroClientInflightPublish rented = session.RentPublish(
            23,
            MqttZeroClientInflightStage.AwaitPubAck,
            waiter);
        Assert.True(ReferenceEquals(rented, first) || ReferenceEquals(rented, second));
    }
}
