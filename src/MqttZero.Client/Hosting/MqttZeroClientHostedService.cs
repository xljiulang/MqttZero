using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MqttZero.Client.Hosting;

/// <summary>
/// 负责启停已注册客户端的宿主服务。
/// </summary>
internal sealed class MqttZeroClientHostedService : IHostedService
{
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(10);

    private readonly MqttZeroClientRegistry _registry;
    private readonly IServiceProvider _services;

    /// <summary>
    /// 负责启停已注册客户端的宿主服务。
    /// </summary>
    public MqttZeroClientHostedService(
        MqttZeroClientRegistry registry,
        IServiceProvider services)
    {
        _registry = registry;
        _services = services;
    }

    /// <summary>
    /// 启动所有已注册客户端。
    /// </summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        foreach (string name in _registry.Names)
        {
            MqttZeroClient client = _services.GetRequiredKeyedService<MqttZeroClient>(name);
            client.Start();
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// 优雅停止所有已注册客户端。
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeout =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(StopTimeout);
        foreach (string name in _registry.Names)
        {
            MqttZeroClient client = _services.GetRequiredKeyedService<MqttZeroClient>(name);
            await client.StopAsync(
                new MqttZeroClientDisconnectOptions(),
                timeout.Token).ConfigureAwait(false);
        }
    }
}
