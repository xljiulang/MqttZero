using MqttZero.Server;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Storage;
using MqttZero.Tests.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Reflection;
using System.Buffers;

namespace MqttZero.Tests.Broker;

public sealed class BrokerCoreRegistrationTests
{
    [Fact]
    public async Task CoreRegistrationAddsDefaultInfrastructure()
    {
        ServiceCollection services = new();
        services.AddMqttZeroBroker(
            options => options.MaximumPacketSize = 256);
        await using ServiceProvider provider = services.BuildServiceProvider();

        MqttZeroBroker concrete =
            provider.GetRequiredService<MqttZeroBroker>();
        IMqttZeroBroker broker =
            provider.GetRequiredService<IMqttZeroBroker>();

        Assert.Same(concrete, broker);
        Assert.Equal(256u, broker.MaximumPacketSize);
        Assert.IsNotType<NullLogger<MqttZeroBroker>>(
            provider.GetRequiredService<ILogger<MqttZeroBroker>>());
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

    [Fact]
    public async Task HostLoggerRegisteredAfterCoreIsUsed()
    {
        ServiceCollection services = new();
        services.AddMqttZeroBroker();
        services.AddLogging();
        await using ServiceProvider provider = services.BuildServiceProvider();

        MqttZeroBroker broker =
            provider.GetRequiredService<MqttZeroBroker>();
        ILogger<MqttZeroBroker> logger =
            provider.GetRequiredService<ILogger<MqttZeroBroker>>();
        FieldInfo? loggerField = typeof(MqttZeroBroker).GetField(
                "_logger",
                BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(loggerField);

        Assert.IsNotType<NullLogger<MqttZeroBroker>>(logger);
        Assert.Same(logger, loggerField.GetValue(broker));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PartialCustomStoreRegistrationIsPreserved(
        bool registerBeforeCore)
    {
        TestSessionStore sessionStore = new();
        ServiceCollection services = new();
        if (registerBeforeCore)
        {
            services.AddSingleton<IMqttZeroSessionStore>(sessionStore);
        }

        services.AddMqttZeroBroker();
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
        if (registerBeforeCore)
        {
            AddCustomStores();
        }

        services.AddMqttZeroBroker();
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

    [Fact]
    public async Task CustomArrayPoolFactoryIsUsedByBroker()
    {
        TrackingArrayPool pool = new();
        ServiceCollection services = new();
        services.AddSingleton<IMqttZeroArrayPoolFactory>(
            new FixedArrayPoolFactory(pool));
        services.AddMqttZeroBroker();
        await using ServiceProvider provider = services.BuildServiceProvider();
        await using MqttZeroBroker broker =
            provider.GetRequiredService<MqttZeroBroker>();
        await broker.StartAsync(TestContext.Current.CancellationToken);

        await broker.PublishAsync(
            new MqttZeroPublishMessage
            {
                Topic = "factory/topic",
                Payload = new ReadOnlySequence<byte>(new byte[128]),
                QualityOfServiceLevel =
                    MqttQualityOfServiceLevel.AtMostOnce
            },
            TestContext.Current.CancellationToken);

        Assert.True(pool.RentCount > 0);
        Assert.Equal(0, pool.OutstandingBytes);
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

    private sealed class FixedArrayPoolFactory(
        ArrayPool<byte> pool) : IMqttZeroArrayPoolFactory
    {
        public ArrayPool<byte> Create()
        {
            return pool;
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

