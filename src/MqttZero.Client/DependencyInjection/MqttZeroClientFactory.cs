using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 按名字创建并持有客户端实例的工厂。
/// </summary>
internal sealed class MqttZeroClientFactory : IMqttZeroClientFactory, IAsyncDisposable
{
    private readonly MqttZeroClientRegistry _registry;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILoggerFactory _loggerFactory;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, Lazy<MqttZeroClient>> _clients = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>
    /// 初始化客户端工厂。
    /// </summary>
    internal MqttZeroClientFactory(
        MqttZeroClientRegistry registry,
        IServiceScopeFactory scopeFactory,
        ILoggerFactory loggerFactory,
        TimeProvider timeProvider)
    {
        _registry = registry;
        _scopeFactory = scopeFactory;
        _loggerFactory = loggerFactory;
        _timeProvider = timeProvider;
    }

    /// <inheritdoc />
    public IReadOnlyCollection<string> ClientNames
    {
        get
        {
            return _registry.Names;
        }
    }

    /// <inheritdoc />
    public bool HasDefaultClient
    {
        get
        {
            return _registry.Contains(Options.DefaultName);
        }
    }

    /// <inheritdoc />
    public IMqttZeroClient GetClient()
    {
        return GetClient(Options.DefaultName);
    }

    /// <inheritdoc />
    public IMqttZeroClient GetClient(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_registry.Contains(name))
        {
            throw new InvalidOperationException(
                name.Length == 0
                    ? "No default MQTT client has been registered."
                    : $"The MQTT client '{name}' has not been registered.");
        }

        Lazy<MqttZeroClient> lazy = _clients.GetOrAdd(
            name,
            clientName => new Lazy<MqttZeroClient>(
                () => CreateClient(clientName),
                LazyThreadSafetyMode.ExecutionAndPublication));
        try
        {
            return lazy.Value;
        }
        catch
        {
            _clients.TryRemove(name, out _);
            throw;
        }
    }

    /// <inheritdoc />
    public bool TryGetClient([NotNullWhen(true)] out IMqttZeroClient? client)
    {
        return TryGetClient(Options.DefaultName, out client);
    }

    /// <inheritdoc />
    public bool TryGetClient(
        string name,
        [NotNullWhen(true)] out IMqttZeroClient? client)
    {
        ArgumentNullException.ThrowIfNull(name);
        if (!_registry.Contains(name))
        {
            client = null;
            return false;
        }

        client = GetClient(name);
        return true;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        foreach (KeyValuePair<string, Lazy<MqttZeroClient>> pair in _clients)
        {
            if (!pair.Value.IsValueCreated)
            {
                continue;
            }

            MqttZeroClient client = pair.Value.Value;
            try
            {
                await client.DisconnectAsync().ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is not OutOfMemoryException)
            {
            }

            await client.DisposeAsync().ConfigureAwait(false);
        }

        _clients.Clear();
    }

    /// <summary>
    /// 创建命名客户端实例。
    /// </summary>
    private MqttZeroClient CreateClient(string name)
    {
        if (!_registry.TryGet(name, out MqttZeroClientDescriptor? descriptor))
        {
            throw new InvalidOperationException(
                $"The MQTT client '{name}' has not been registered.");
        }

        using IServiceScope resolutionScope = _scopeFactory.CreateScope();
        IMqttZeroClientTransport transport = descriptor.Transport == null
            ? new MqttZeroDefaultClientTransport()
            : descriptor.Transport(resolutionScope.ServiceProvider);
        List<IMqttZeroClientPublishInterceptor> publishInterceptors = [];
        foreach (Func<IServiceProvider, IMqttZeroClientPublishInterceptor> factory in descriptor.PublishInterceptors)
        {
            publishInterceptors.Add(factory(resolutionScope.ServiceProvider));
        }

        List<IMqttZeroClientConnectionInterceptor> connectionInterceptors = [];
        foreach (Func<IServiceProvider, IMqttZeroClientConnectionInterceptor> factory in descriptor.ConnectionInterceptors)
        {
            connectionInterceptors.Add(factory(resolutionScope.ServiceProvider));
        }

        return new MqttZeroClient(
            name,
            Options.Create(descriptor.Options),
            transport,
            _scopeFactory,
            descriptor.Handlers,
            publishInterceptors,
            connectionInterceptors,
            _loggerFactory.CreateLogger<MqttZeroClient>(),
            _timeProvider);
    }
}
