using MqttZero.Server;
using MqttZero.Server.Broker;
using MqttZero.Server.Storage;
using MqttZero.Tests.Support;
using Microsoft.Extensions.DependencyInjection;

namespace MqttZero.Tests.Broker;

public sealed class BrokerCoreRegistrationTests
{
    [Fact]
    public async Task CoreRegistrationAddsDefaultInfrastructure()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddMqttZeroBrokerCore(
            options => options.MaxPacketSize = 256);
        await using ServiceProvider provider = services.BuildServiceProvider();

        MqttZeroBroker concrete =
            provider.GetRequiredService<MqttZeroBroker>();
        IMqttZeroBroker broker =
            provider.GetRequiredService<IMqttZeroBroker>();

        Assert.Same(concrete, broker);
        Assert.Equal(256, broker.MaximumPacketSize);
        Assert.Same(
            TimeProvider.System,
            provider.GetRequiredService<TimeProvider>());
        Assert.IsType<MqttZeroNoopSessionStore>(
            provider.GetRequiredService<IMqttZeroSessionStore>());
        Assert.IsType<MqttZeroNoopMessageStore>(
            provider.GetRequiredService<IMqttZeroMessageStore>());
        Assert.IsType<MqttZeroNoopRetainedMessageStore>(
            provider.GetRequiredService<IMqttZeroRetainedMessageStore>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PartialCustomStoreRegistrationIsPreserved(
        bool registerBeforeCore)
    {
        TestSessionStore sessionStore = new();
        ServiceCollection services = new();
        services.AddLogging();
        if (registerBeforeCore)
        {
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
        }

        services.AddMqttZeroBrokerCore();
        if (!registerBeforeCore)
        {
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
        }

        await using ServiceProvider provider = services.BuildServiceProvider();
        await using MqttZeroBroker broker =
            provider.GetRequiredService<MqttZeroBroker>();

        Assert.Same(
            sessionStore,
            provider.GetRequiredService<IMqttZeroSessionStore>());
        Assert.IsType<MqttZeroNoopMessageStore>(
            provider.GetRequiredService<IMqttZeroMessageStore>());
        Assert.IsType<MqttZeroNoopRetainedMessageStore>(
            provider.GetRequiredService<IMqttZeroRetainedMessageStore>());
        Assert.NotNull(broker);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CompleteCustomStoreRegistrationIsPreserved(
        bool registerBeforeCore)
    {
        TestSessionStore sessionStore = new();
        InMemoryMessageStore messageStore = new();
        TestRetainedStore retainedStore = new();
        ServiceCollection services = new();
        services.AddLogging();
        if (registerBeforeCore)
        {
            AddCustomStores();
        }

        services.AddMqttZeroBrokerCore();
        if (!registerBeforeCore)
        {
            AddCustomStores();
        }

        await using ServiceProvider provider = services.BuildServiceProvider();
        await using MqttZeroBroker broker =
            provider.GetRequiredService<MqttZeroBroker>();

        Assert.Same(
            sessionStore,
            provider.GetRequiredService<IMqttZeroSessionStore>());
        Assert.Same(
            messageStore,
            provider.GetRequiredService<IMqttZeroMessageStore>());
        Assert.Same(
            retainedStore,
            provider.GetRequiredService<IMqttZeroRetainedMessageStore>());
        Assert.NotNull(broker);
        return;

        void AddCustomStores()
        {
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
            services.AddSingleton<IMqttZeroMessageStore>(messageStore);
            services.AddSingleton<IMqttZeroRetainedMessageStore>(
                retainedStore);
        }
    }

    private sealed class TestSessionStore : IMqttZeroSessionStore
    {
        public bool IsEnabled => false;

        public ValueTask<IReadOnlyList<MqttZeroPersistedSession>>
            LoadAllAsync(CancellationToken cancellationToken)
        {
            return ValueTask.FromResult<
                IReadOnlyList<MqttZeroPersistedSession>>([]);
        }

        public ValueTask SaveAsync(
            MqttZeroPersistedSession session,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask DeleteAsync(
            string clientId,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }

    private sealed class TestRetainedStore : IMqttZeroRetainedMessageStore
    {
        public bool IsEnabled => false;

        public ValueTask<IReadOnlyList<MqttZeroPersistedRetainedMessage>>
            LoadAllAsync(CancellationToken cancellationToken)
        {
            return ValueTask.FromResult<
                IReadOnlyList<MqttZeroPersistedRetainedMessage>>([]);
        }

        public ValueTask SaveAsync(
            MqttZeroPersistedRetainedMessage message,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask DeleteAsync(
            string topic,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }
}
