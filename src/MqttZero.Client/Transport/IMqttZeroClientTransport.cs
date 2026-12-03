using System.IO.Pipelines;

namespace MqttZero.Client.Transport;

/// <summary>
/// 为客户端建立一条双工字节管道。
/// </summary>
public interface IMqttZeroClientTransport
{
    /// <summary>
    /// 建立连接并返回可读写的双工管道。
    /// </summary>
    /// <param name="context">连接参数。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>已连接的双工管道。</returns>
    ValueTask<IDuplexPipe> ConnectAsync(
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken);
}
