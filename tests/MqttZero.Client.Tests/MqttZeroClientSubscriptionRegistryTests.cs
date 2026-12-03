using MqttZero.Client.Registration;
using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientSubscriptionRegistryTests
{
    [Fact]
    public void AppliesOnlySuccessfulSubscribeAndUnsubscribeResults()
    {
        MqttZeroTopicFilter initial = "initial/#";
        MqttZeroTopicFilter accepted = "accepted/#";
        MqttZeroTopicFilter rejected = "rejected/#";
        MqttZeroClientSubscriptionRegistry registry = new(
            [
                new MqttZeroClientInstanceMessageHandlerRegistration
                {
                    Subscription = new MqttZeroClientSubscription
                    {
                        TopicFilter = initial
                    },
                    Handler = new NoopHandler()
                }
            ]);
        Assert.Empty(registry.SnapshotActive());

        MqttZeroClientSubscription[] subscriptions =
        [
            new() { TopicFilter = accepted },
            new() { TopicFilter = rejected }
        ];
        registry.ApplySubscribeResults(
            subscriptions,
            [
                new MqttZeroClientSubscribeReason(accepted, 0),
                new MqttZeroClientSubscribeReason(
                    rejected,
                    (byte)MqttReasonCode.NotAuthorized)
            ]);

        Assert.Equal([accepted], registry.SnapshotActive());
        Assert.Contains(
            registry.SnapshotDesired(),
            item => item.TopicFilter == accepted);
        Assert.DoesNotContain(
            registry.SnapshotDesired(),
            item => item.TopicFilter == rejected);

        registry.ApplyUnsubscribeResults(
            [
                new MqttZeroClientUnsubscribeResult(
                    accepted,
                    MqttReasonCode.NotAuthorized),
                new MqttZeroClientUnsubscribeResult(
                    initial,
                    MqttReasonCode.Success)
            ]);

        Assert.Equal([accepted], registry.SnapshotActive());
        Assert.DoesNotContain(
            registry.SnapshotDesired(),
            item => item.TopicFilter == initial);
    }

    private sealed class NoopHandler : IMqttZeroClientMessageHandler
    {
        public ValueTask HandleAsync(
            MqttZeroClientMessageContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }
}
