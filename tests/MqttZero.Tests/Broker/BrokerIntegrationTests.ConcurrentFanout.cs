using Microsoft.AspNetCore.Builder;
using MQTTnet;
using MQTTnet.Protocol;
using MqttZero.Server.Scheduling;
using System.Buffers;

namespace MqttZero.Tests.Broker
{
    public sealed partial class BrokerIntegrationTests
    {
        private const int ConcurrentFanoutShardCount = 4;
        private const int ConcurrentFanoutMessageCount = 10;

        /// <summary>
        /// 两个分片上的发布方互相订阅并发发布时，不得因为跨分片等待而卡死。
        /// </summary>
        [Fact(Timeout = 30_000)]
        public async Task ConcurrentPublishersOnDifferentShardsDoNotDeadlock()
        {
            int port = GetFreePort();
            await using WebApplication app = await StartTcpBrokerAsync(
                port,
                options => options.EventLoopShardCount =
                    ConcurrentFanoutShardCount);
            CancellationToken cancellationToken =
                TestContext.Current.CancellationToken;
            (string firstClientId, string secondClientId) =
                FindClientIdsOnDifferentShards(
                    ConcurrentFanoutShardCount,
                    "fanout-peer-a",
                    "fanout-peer-b");
            MqttClientFactory factory = new();
            using IMqttClient first = factory.CreateMqttClient();
            using IMqttClient second = factory.CreateMqttClient();
            int firstReceived = 0;
            int secondReceived = 0;
            first.ApplicationMessageReceivedAsync += _ =>
            {
                Interlocked.Increment(ref firstReceived);
                return Task.CompletedTask;
            };
            second.ApplicationMessageReceivedAsync += _ =>
            {
                Interlocked.Increment(ref secondReceived);
                return Task.CompletedTask;
            };
            await first.ConnectAsync(
                CreateClientOptions(port, firstClientId),
                cancellationToken);
            await second.ConnectAsync(
                CreateClientOptions(port, secondClientId),
                cancellationToken);
            await first.SubscribeAsync(
                CreateSubscribeOptions("fanout/deadlock"),
                cancellationToken);
            await second.SubscribeAsync(
                CreateSubscribeOptions("fanout/deadlock"),
                cancellationToken);

            Task firstPublish = PublishManyAsync(
                first,
                ConcurrentFanoutMessageCount,
                cancellationToken);
            Task secondPublish = PublishManyAsync(
                second,
                ConcurrentFanoutMessageCount,
                cancellationToken);
            await Task.WhenAll(firstPublish, secondPublish)
                .WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);

            int expected = ConcurrentFanoutMessageCount * 2;
            await WaitUntilAsync(
                () => Volatile.Read(ref firstReceived) >= expected &&
                    Volatile.Read(ref secondReceived) >= expected,
                cancellationToken);
            Assert.Equal(expected, Volatile.Read(ref firstReceived));
            Assert.Equal(expected, Volatile.Read(ref secondReceived));
        }

        private static async Task PublishManyAsync(
            IMqttClient client,
            int count,
            CancellationToken cancellationToken)
        {
            for (int index = 0; index < count; index++)
            {
                await client.PublishAsync(
                    CreatePublishOptions("fanout/deadlock"),
                    cancellationToken);
            }
        }

        private static (string First, string Second)
            FindClientIdsOnDifferentShards(
                int shardCount,
                string firstPrefix,
                string secondPrefix)
        {
            MqttZeroSessionShardMap map = new(
                shardCount,
                ArrayPool<byte>.Shared);
            string first = firstPrefix;
            int firstShard = map.GetShardId(first);
            for (int index = 0; index < 512; index++)
            {
                string candidate = $"{secondPrefix}{index}";
                if (map.GetShardId(candidate) != firstShard)
                {
                    return (first, candidate);
                }
            }

            throw new InvalidOperationException(
                "Could not find two client identifiers on different shards.");
        }
    }
}
