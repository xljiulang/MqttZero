using MqttQualityOfServiceLevel = MqttZero.Protocol.MqttQualityOfServiceLevel;
using MqttZero.Server;
using MqttZero.AspNetCore;
using MqttZero.Server.Retained;
using MqttZero.Server.Storage;
using Microsoft.Extensions.DependencyInjection;
using System.Buffers;

namespace MqttZero.Tests.Broker
{
    public sealed class BrokerInterfaceTests
    {
        [Fact]
        public async Task AddMqttZeroRegistersTheBrokerInterfaceAsASingleton()
        {
            ServiceCollection services = new();
            services.AddMqttZero(options => options.MaximumPacketSize = 256);
            await using ServiceProvider provider = services.BuildServiceProvider();

            IMqttZeroBroker broker = provider.GetRequiredService<IMqttZeroBroker>();
            IMqttZeroBroker resolvedAgain =
                provider.GetRequiredService<IMqttZeroBroker>();

            Assert.Same(broker, resolvedAgain);
            Assert.Equal(256u, broker.MaximumPacketSize);
        }

        [Fact]
        public async Task InterfaceConveniencePublishUsesTheBrokerPipeline()
        {
            ServiceCollection services = new();
            services.AddMqttZeroBroker();
            await using ServiceProvider provider = services.BuildServiceProvider();
            IMqttZeroBroker broker = provider.GetRequiredService<IMqttZeroBroker>();
            await broker.StartAsync(TestContext.Current.CancellationToken);
            try
            {
                await broker.PublishAsync(
                    "api/interface",
                    new ReadOnlySequence<byte>("interface"u8.ToArray()),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    true,
                    TestContext.Current.CancellationToken);

                MqttZeroRetainedMessageSnapshot retained =
                    Assert.Single(broker.GetRetainedMessageSnapshots());
                Assert.Equal("api/interface", retained.Topic);
                Assert.Equal(9, retained.PayloadLength);
            }
            finally
            {
                await broker.StopAsync(TestContext.Current.CancellationToken);
            }
        }

        [Fact]
        public void AddMqttZeroRegistersDefaultInfrastructure()
        {
            ServiceCollection services = new();
            services.AddMqttZero();
            using ServiceProvider provider = services.BuildServiceProvider();

            Assert.IsType<MqttZeroNoopSessionStore>(
                provider.GetRequiredService<IMqttZeroSessionStore>());
            Assert.IsType<MqttZeroNoopMessageStore>(
                provider.GetRequiredService<IMqttZeroMessageStore>());
            Assert.IsType<MqttZeroNoopRetainedMessageStore>(
                provider.GetRequiredService<IMqttZeroRetainedMessageStore>());
            Assert.Same(
                TimeProvider.System,
                provider.GetRequiredService<TimeProvider>());
        }
    }
}
