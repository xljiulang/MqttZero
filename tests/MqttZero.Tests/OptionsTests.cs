using MqttZero.Server;
using MqttZero.Server.Broker;
using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Routing;
using MqttZero.Server.Sessions;
namespace MqttZero.Tests
{
    public sealed class OptionsTests
    {
        [Fact]
        public void DefaultsMatchDocumentedCapacity()
        {
            MqttZeroOptions options = new();

            Assert.Equal(20_000, options.MaxActiveConnections);
            Assert.Equal(20_000, options.MaxSessions);
            Assert.Equal(1_000, options.MaxSubscriptionsPerSession);
            Assert.Equal(32, options.MaxInflight);
            Assert.Equal(100, options.MaxAwaitingPubRel);
            Assert.Equal(1_000, options.MaxMessageQueueLength);
            Assert.True(options.StoreQos0InQueue);
            Assert.Equal(1024 * 1024, options.MaxPacketSize);
            Assert.Equal(512L * 1024 * 1024, options.MaxBufferedBytes);
            Assert.Equal(0, options.MaxRetainedMessages);
            Assert.Equal(256L * 1024 * 1024, options.MaxRetainedBytes);
            Assert.Equal(TimeSpan.FromSeconds(15), options.ConnectTimeout);
            Assert.Equal(TimeSpan.FromSeconds(30), options.IncompletePacketTimeout);
            Assert.Null(options.MaxSessionExpiryInterval);
            Assert.Equal(TimeSpan.FromMilliseconds(500), options.KeepAliveCheckInterval);
            Assert.Equal(ushort.MaxValue, options.TopicAliasMaximum);
        }

        [Fact]
        public void BrokerRejectsNonPositivePacketSize()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                MqttZeroBroker.Create(
                    new MqttZeroOptions
                    {
                        MaxPacketSize = 0
                    },
                    TimeProvider.System));
        }
    }
}
