using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MqttZero.Client.Registration;

/// <summary>
/// 按 named options 创建瞬态客户端实例。
/// </summary>
internal sealed class MqttZeroClientFactory : IMqttZeroClientFactory
{
    private readonly IOptionsMonitor<MqttZeroClientOptions> _options;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILoggerFactory _loggerFactory;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// 初始化客户端工厂。
    /// </summary>
    /// <param name="options">named options。</param>
    /// <param name="scopeFactory">客户端依赖 scope 工厂。</param>
    /// <param name="loggerFactory">日志工厂。</param>
    /// <param name="timeProvider">时间提供者。</param>
    internal MqttZeroClientFactory(
        IOptionsMonitor<MqttZeroClientOptions> options,
        IServiceScopeFactory scopeFactory,
        ILoggerFactory loggerFactory,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        ArgumentNullException.ThrowIfNull(timeProvider);
        _options = options;
        _scopeFactory = scopeFactory;
        _loggerFactory = loggerFactory;
        _timeProvider = timeProvider;
    }

    /// <inheritdoc />
    public IMqttZeroClient CreateClient()
    {
        return CreateClient(Options.DefaultName);
    }

    /// <inheritdoc />
    public IMqttZeroClient CreateClient(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        MqttZeroClientOptions options = _options.Get(name);
        AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
        try
        {
            IServiceProvider services = scope.ServiceProvider;
            IMqttZeroClientTransport transport = options.TransportFactory == null
                ? new MqttZeroDefaultClientTransport()
                : options.TransportFactory(services);
            List<IMqttZeroClientPublishInterceptor> publishInterceptors = [];
            foreach (Func<IServiceProvider, IMqttZeroClientPublishInterceptor> factory in options.PublishInterceptors)
            {
                publishInterceptors.Add(factory(services));
            }

            List<IMqttZeroClientConnectionInterceptor> connectionInterceptors = [];
            foreach (Func<IServiceProvider, IMqttZeroClientConnectionInterceptor> factory in options.ConnectionInterceptors)
            {
                connectionInterceptors.Add(factory(services));
            }

            return new MqttZeroClient(
                name,
                options,
                transport,
                scope,
                _scopeFactory,
                options.HandlerRegistrations,
                publishInterceptors,
                connectionInterceptors,
                _loggerFactory.CreateLogger<MqttZeroClient>(),
                _timeProvider);
        }
        catch
        {
            scope.DisposeAsync().AsTask().GetAwaiter().GetResult();
            throw;
        }
    }
}
