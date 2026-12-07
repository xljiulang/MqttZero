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
                    Subscription = new MqttZeroClientSubscriptionOptions
                    {
                        TopicFilter = initial
                    },
                    Handler = new NoopHandler()
                }
            ]);
        Assert.Empty(registry.SnapshotActive());

        MqttZeroClientSubscriptionOptions[] subscriptions =
        [
            new() { TopicFilter = accepted },
            new() { TopicFilter = rejected }
        ];
        registry.ApplySubscribeResults(
            subscriptions,
            [
                new MqttZeroSubscriptionResult(
                    accepted,
                    MqttQualityOfServiceLevel.AtMostOnce,
                    MqttReasonCode.Success),
                new MqttZeroSubscriptionResult(
                    rejected,
                    MqttQualityOfServiceLevel.AtMostOnce,
                    MqttReasonCode.NotAuthorized)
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
                new MqttZeroUnsubscriptionResult(
                    accepted,
                    MqttReasonCode.NotAuthorized),
                new MqttZeroUnsubscriptionResult(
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
