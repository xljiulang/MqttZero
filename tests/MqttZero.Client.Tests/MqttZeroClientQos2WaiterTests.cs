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
}
