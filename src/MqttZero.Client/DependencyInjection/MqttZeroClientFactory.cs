using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;

namespace MqttZero.Client.DependencyInjection;

/// <summary>
/// 按名字创建并持有客户端实例的工厂。
/// </summary>
public sealed class MqttZeroClientFactory : IMqttZeroClientFactory, IAsyncDisposable, IDisposable
{
    private readonly MqttZeroClientRegistry _registry;
    private readonly IServiceScopeFactory? _scopeFactory;
    private readonly ILoggerFactory _loggerFactory;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, Lazy<MqttZeroClient>> _clients = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>
    /// 初始化非 DI 场景使用的工厂。
    /// </summary>
    /// <param name="scopeFactory">可选的 scope 工厂；typed handler 需要它。</param>
    /// <param name="loggerFactory">可选的日志工厂。</param>
    /// <param name="timeProvider">可选的时间提供者。</param>
    public MqttZeroClientFactory(
        IServiceScopeFactory? scopeFactory = null,
        ILoggerFactory? loggerFactory = null,
        TimeProvider? timeProvider = null)
        : this(
            new MqttZeroClientRegistry(),
            scopeFactory,
            loggerFactory,
            timeProvider)
    {
    }

    /// <summary>
    /// 初始化客户端工厂。
    /// </summary>
    internal MqttZeroClientFactory(
        MqttZeroClientRegistry registry,
        IServiceScopeFactory? scopeFactory,
        ILoggerFactory? loggerFactory,
        TimeProvider? timeProvider)
    {
        _registry = registry;
        _scopeFactory = scopeFactory;
        _loggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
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

    /// <summary>
    /// 注册一个命名客户端；同名重复调用合并配置与注册。
    /// </summary>
    /// <param name="name">客户端注册名。</param>
    /// <param name="configure">可选的客户端配置回调。</param>
    /// <returns>客户端构建器。</returns>
    public IMqttZeroClientBuilder AddClient(
        string name,
        Action<MqttZeroClientOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(name);
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_clients.ContainsKey(name))
        {
            throw new InvalidOperationException(
                $"The MQTT client '{name}' has already been created and cannot be reconfigured.");
        }

        MqttZeroClientDescriptor descriptor = _registry.GetOrAdd(name);
        configure?.Invoke(descriptor.Options);
        return new MqttZeroClientDescriptorBuilder(descriptor, services: null);
    }

    /// <summary>
    /// 注册默认客户端。
    /// </summary>
    /// <param name="configure">可选的客户端配置回调。</param>
    /// <returns>客户端构建器。</returns>
    public IMqttZeroClientBuilder AddDefaultClient(
        Action<MqttZeroClientOptions>? configure = null)
    {
        return AddClient(Options.DefaultName, configure);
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
    /// 同步释放工厂；宿主同步释放容器时使用。
    /// </summary>
    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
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

        bool requiresScope = false;
        foreach (MqttZeroClientHandlerRegistration registration in descriptor.Handlers)
        {
            if (registration is MqttZeroClientTypedHandlerRegistration)
            {
                requiresScope = true;
                break;
            }
        }

        if (requiresScope && _scopeFactory == null)
        {
            throw new InvalidOperationException(
                $"The MQTT client '{name}' uses typed handlers but no IServiceScopeFactory was provided.");
        }

        return new MqttZeroClient(
            name,
            Options.Create(descriptor.Options),
            descriptor.Transport ?? new MqttZeroDefaultClientTransport(),
            _scopeFactory,
            descriptor.Handlers,
            descriptor.PublishInterceptors,
            descriptor.ConnectionInterceptors,
            _loggerFactory.CreateLogger<MqttZeroClient>(),
            _timeProvider);
    }
}
