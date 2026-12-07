using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientQos2WaiterTests
{
    [Fact]
    public void OldPubRecWaiterCannotTimeoutNewPubCompStage()
    {
        MqttZeroClientProtocolSession session = new();
        MqttZeroClientAcknowledgementWaiter first = session.RentWaiter();
        MqttZeroClientAcknowledgementWaiter second = session.RentWaiter();
        const ushort packetIdentifier = 7;
        session.Register(new MqttZeroClientInflightPublishEntry
        {
            PacketIdentifier = packetIdentifier,
            Stage = MqttZeroPublishAcknowledgementStage.AwaitPubRec,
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
        MqttZeroClientProtocolSession session = new();
        MqttZeroClientAcknowledgementWaiter waiter = session.RentWaiter();
        MqttZeroClientInflightPublishEntry entry = session.RentPublish(
            7,
            MqttZeroPublishAcknowledgementStage.AwaitPubAck,
            waiter);
        session.Register(entry);
        Assert.True(session.TryRemove(7, out MqttZeroClientInflightPublishEntry? removed));
        session.ReturnPublish(removed);

        MqttZeroClientInflightPublishEntry again = session.RentPublish(
            9,
            MqttZeroPublishAcknowledgementStage.AwaitPubRec,
            waiter);

        Assert.Same(entry, again);
        Assert.Equal((ushort)9, again.PacketIdentifier);
        Assert.Equal(MqttZeroPublishAcknowledgementStage.AwaitPubRec, again.Stage);
        Assert.Null(again.NextWaiter);
    }

    [Fact]
    public void TimeoutReturnsTheEntryToThePool()
    {
        MqttZeroClientProtocolSession session = new();
        MqttZeroClientAcknowledgementWaiter waiter = session.RentWaiter();
        MqttZeroClientInflightPublishEntry entry = session.RentPublish(
            11,
            MqttZeroPublishAcknowledgementStage.AwaitPubAck,
            waiter);
        session.Register(entry);

        Assert.True(session.TryTimeout(
            11,
            waiter,
            waiter.Version,
            new TimeoutException("timeout")));

        MqttZeroClientInflightPublishEntry again = session.RentPublish(
            12,
            MqttZeroPublishAcknowledgementStage.AwaitPubAck,
            waiter);
        Assert.Same(entry, again);
    }

    [Fact]
    public void FailAllReturnsEveryEntryToThePool()
    {
        MqttZeroClientProtocolSession session = new();
        MqttZeroClientAcknowledgementWaiter waiter = session.RentWaiter();
        MqttZeroClientInflightPublishEntry first = session.RentPublish(
            21,
            MqttZeroPublishAcknowledgementStage.AwaitPubAck,
            waiter);
        MqttZeroClientInflightPublishEntry second = session.RentPublish(
            22,
            MqttZeroPublishAcknowledgementStage.AwaitPubAck,
            waiter);
        session.Register(first);
        session.Register(second);

        session.FailAll(new InvalidOperationException("failed"));

        MqttZeroClientInflightPublishEntry rented = session.RentPublish(
            23,
            MqttZeroPublishAcknowledgementStage.AwaitPubAck,
            waiter);
        Assert.True(ReferenceEquals(rented, first) || ReferenceEquals(rented, second));
    }
}
