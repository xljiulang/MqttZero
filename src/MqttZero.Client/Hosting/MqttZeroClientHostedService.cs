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
    private readonly IMqttZeroClientFactory _factory;

    /// <summary>
    /// 实现 MqttZeroClientHostedService 的逻辑。
    /// </summary>
    public MqttZeroClientHostedService(
        MqttZeroClientRegistry registry,
        IMqttZeroClientFactory factory)
    {
        _registry = registry;
        _factory = factory;
    }

    /// <summary>
    /// 实现 StartAsync 的逻辑。
    /// </summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        foreach (string name in _registry.Names)
        {
            MqttZeroClient client = (MqttZeroClient)_factory.GetClient(name);
            client.Start();
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// 实现 StopAsync 的逻辑。
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeout =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(StopTimeout);
        foreach (string name in _registry.Names)
        {
            MqttZeroClient client = (MqttZeroClient)_factory.GetClient(name);
            await client.StopAsync(
                new MqttZeroClientDisconnectOptions(),
                timeout.Token).ConfigureAwait(false);
        }
    }
}
