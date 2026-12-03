using Microsoft.Extensions.DependencyInjection;
using MqttZero.Client.Interceptors;
using MqttZero.Client.Transport;
using MqttZero.Protocol;
using System.IO.Pipelines;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientDependencyLifetimeTests
{
    [Fact]
    public async Task CreatesIndependentTransientDependenciesForEachClient()
    {
        ServiceCollection services = CreateServices();
        services.AddSingleton<DependencyTracker>();
        services.AddMqttZeroClient("edge", ConfigureValidOptions)
            .UseTransport<TrackedTransport>()
            .AddPublishInterceptor<TrackedPublishInterceptor>()
            .AddConnectionObserver<TrackedConnectionObserver>();
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        DependencyTracker tracker = provider.GetRequiredService<DependencyTracker>();

        await using IMqttZeroClient first = factory.CreateClient("edge");
        await using IMqttZeroClient second = factory.CreateClient("edge");

        Assert.NotSame(first, second);
        Assert.Equal(2, tracker.CreatedCount<TrackedTransport>());
        Assert.Equal(2, tracker.CreatedCount<TrackedPublishInterceptor>());
        Assert.Equal(2, tracker.CreatedCount<TrackedConnectionObserver>());
    }

    [Fact]
    public async Task DisposesTransientDependenciesWithTheirClient()
    {
        ServiceCollection services = CreateServices();
        services.AddSingleton<DependencyTracker>();
        services.AddMqttZeroClient("edge", ConfigureValidOptions)
            .UseTransport<TrackedTransport>()
            .AddPublishInterceptor<TrackedPublishInterceptor>();
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        DependencyTracker tracker = provider.GetRequiredService<DependencyTracker>();
        IMqttZeroClient first = factory.CreateClient("edge");
        await using IMqttZeroClient second = factory.CreateClient("edge");

        await first.DisposeAsync();

        Assert.Equal(1, tracker.DisposedCount<TrackedTransport>());
        Assert.Equal(1, tracker.DisposedCount<TrackedPublishInterceptor>());
    }

    [Fact]
    public async Task DoesNotDisposeCallerOwnedDependencies()
    {
        OwnedTransport transport = new();
        OwnedPublishInterceptor interceptor = new();
        ServiceCollection services = CreateServices();
        services.AddMqttZeroClient("edge", ConfigureValidOptions)
            .UseTransport(transport)
            .AddPublishInterceptor(interceptor);
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        IMqttZeroClient client = factory.CreateClient("edge");

        await client.DisposeAsync();

        Assert.False(transport.IsDisposed);
        Assert.False(interceptor.IsDisposed);
    }

    [Fact]
    public async Task DisposesDependenciesWhenClientConstructionFails()
    {
        ServiceCollection services = CreateServices();
        services.AddSingleton<DependencyTracker>();
        services.AddMqttZeroClient("edge", options =>
            options.ProtocolVersion = MqttProtocolVersion.V500)
            .UseTransport<TrackedTransport>();
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        DependencyTracker tracker = provider.GetRequiredService<DependencyTracker>();

        Assert.Throws<ArgumentException>(() => factory.CreateClient("edge"));
        Assert.Equal(1, tracker.CreatedCount<TrackedTransport>());
        Assert.Equal(1, tracker.DisposedCount<TrackedTransport>());
    }

    [Fact]
    public async Task DisposesAsyncOnlyDependenciesWhenClientConstructionFails()
    {
        ServiceCollection services = CreateServices();
        services.AddSingleton<DependencyTracker>();
        services.AddMqttZeroClient("edge", options =>
            options.ProtocolVersion = MqttProtocolVersion.V500)
            .UseTransport<AsyncTrackedTransport>();
        await using ServiceProvider provider = services.BuildServiceProvider();
        IMqttZeroClientFactory factory =
            provider.GetRequiredService<IMqttZeroClientFactory>();
        DependencyTracker tracker = provider.GetRequiredService<DependencyTracker>();

        Assert.Throws<ArgumentException>(() => factory.CreateClient("edge"));
        Assert.Equal(1, tracker.CreatedCount<AsyncTrackedTransport>());
        Assert.Equal(1, tracker.DisposedCount<AsyncTrackedTransport>());
    }

    private static ServiceCollection CreateServices()
    {
        ServiceCollection services = new();
        services.AddLogging();
        return services;
    }

    private static void ConfigureValidOptions(MqttZeroClientOptions options)
    {
        options.EndPoint = new Uri("mqtt://127.0.0.1:1883");
        options.ProtocolVersion = MqttProtocolVersion.V500;
    }

    private sealed class DependencyTracker
    {
        private readonly List<object> _created = [];
        private readonly List<object> _disposed = [];

        public void Register(object instance)
        {
            lock (_created)
            {
                _created.Add(instance);
            }
        }

        public void MarkDisposed(object instance)
        {
            lock (_disposed)
            {
                _disposed.Add(instance);
            }
        }

        public int CreatedCount<T>()
        {
            lock (_created)
            {
                return _created.Count(static item => item is T);
            }
        }

        public int DisposedCount<T>()
        {
            lock (_disposed)
            {
                return _disposed.Count(static item => item is T);
            }
        }
    }

    private sealed class TrackedTransport : IMqttZeroClientTransport, IDisposable
    {
        private readonly DependencyTracker _tracker;

        public TrackedTransport(DependencyTracker tracker)
        {
            _tracker = tracker;
            tracker.Register(this);
        }

        public ValueTask<IDuplexPipe> ConnectAsync(
            MqttZeroClientTransportContext context,
            CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("Connect is not used by this test.");
        }

        public void Dispose()
        {
            _tracker.MarkDisposed(this);
        }
    }

    private sealed class TrackedPublishInterceptor
        : IMqttZeroClientPublishInterceptor, IDisposable
    {
        private readonly DependencyTracker _tracker;

        public TrackedPublishInterceptor(DependencyTracker tracker)
        {
            _tracker = tracker;
            tracker.Register(this);
        }

        public ValueTask<MqttZeroClientInterceptionResult> InterceptAsync(
            MqttZeroClientPublishContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.FromResult(MqttZeroClientInterceptionResult.Continue);
        }

        public void Dispose()
        {
            _tracker.MarkDisposed(this);
        }
    }

    private sealed class TrackedConnectionObserver
        : IMqttZeroClientConnectionObserver, IDisposable
    {
        private readonly DependencyTracker _tracker;

        public TrackedConnectionObserver(DependencyTracker tracker)
        {
            _tracker = tracker;
            tracker.Register(this);
        }

        public ValueTask OnConnectedAsync(
            MqttZeroClientConnectedContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(
            MqttZeroClientDisconnectedContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }

        public void Dispose()
        {
            _tracker.MarkDisposed(this);
        }
    }

    private sealed class AsyncTrackedTransport
        : IMqttZeroClientTransport, IAsyncDisposable
    {
        private readonly DependencyTracker _tracker;

        public AsyncTrackedTransport(DependencyTracker tracker)
        {
            _tracker = tracker;
            tracker.Register(this);
        }

        public ValueTask<IDuplexPipe> ConnectAsync(
            MqttZeroClientTransportContext context,
            CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("Connect is not used by this test.");
        }

        public ValueTask DisposeAsync()
        {
            _tracker.MarkDisposed(this);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class OwnedTransport : IMqttZeroClientTransport, IDisposable
    {
        public bool IsDisposed { get; private set; }

        public ValueTask<IDuplexPipe> ConnectAsync(
            MqttZeroClientTransportContext context,
            CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("Connect is not used by this test.");
        }

        public void Dispose()
        {
            IsDisposed = true;
        }
    }

    private sealed class OwnedPublishInterceptor
        : IMqttZeroClientPublishInterceptor, IDisposable
    {
        public bool IsDisposed { get; private set; }

        public ValueTask<MqttZeroClientInterceptionResult> InterceptAsync(
            MqttZeroClientPublishContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.FromResult(MqttZeroClientInterceptionResult.Continue);
        }

        public void Dispose()
        {
            IsDisposed = true;
        }
    }
}
