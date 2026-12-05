using System.Net;
using TouchSocket.Core;
using TouchSocket.Mqtt;
using TouchSocket.Sockets;

namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 用 TouchSocket 的 MQTT TCP 服务作为基准对照 Broker。
/// </summary>
internal static class TouchSocketBrokerHost
{
    /// <summary>
    /// 在回环地址上启动服务并等待取消。
    /// </summary>
    /// <param name="port">监听端口。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    public static async Task RunAsync(
        int port,
        CancellationToken cancellationToken)
    {
        int publishConcurrency = ResolvePublishConcurrency(
            Environment.ProcessorCount);
        MqttTcpService service = new();
        try
        {
            await service.SetupAsync(
                CreateConfig(port, publishConcurrency))
                .ConfigureAwait(false);
            await service.StartAsync(cancellationToken)
                .ConfigureAwait(false);
            Console.WriteLine("READY");
            try
            {
                await Task.Delay(
                    Timeout.InfiniteTimeSpan,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (cancellationToken.IsCancellationRequested)
            {
            }
        }
        finally
        {
            await service.StopAsync(CancellationToken.None)
                .ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 创建与其它 Broker 对齐的 TouchSocket 基准配置。
    /// </summary>
    /// <param name="port">监听端口。</param>
    /// <param name="publishConcurrency">每个连接的发布并发度。</param>
    /// <returns>TouchSocket 服务配置。</returns>
    internal static TouchSocketConfig CreateConfig(
        int port,
        int publishConcurrency)
    {
        return new TouchSocketConfig()
            .SetListenIPHosts(
                new IPHost(IPAddress.Loopback, port))
            .SetNoDelay(true)
            .SetMqttBrokerOption(option =>
            {
                option.MessageCapacity = 100_000;
                option.PublishConcurrency = publishConcurrency;
            });
    }

    /// <summary>
    /// 解析每个连接的发布并发度。
    /// </summary>
    /// <param name="processorCount">可用处理器数。</param>
    /// <returns>固定为 1，保持单连接发布顺序。</returns>
    public static int ResolvePublishConcurrency(int processorCount)
    {
        _ = processorCount;
        return 1;
    }
}
