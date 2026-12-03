namespace MqttZero.Client;

/// <summary>
/// 按 named options 创建瞬态客户端实例。
/// </summary>
public interface IMqttZeroClientFactory
{
    /// <summary>
    /// 使用默认 named options 创建客户端。
    /// </summary>
    /// <returns>新的客户端实例；调用方负责连接和释放。</returns>
    IMqttZeroClient CreateClient();

    /// <summary>
    /// 使用指定 named options 创建客户端。
    /// </summary>
    /// <param name="name">named options 名称。</param>
    /// <returns>新的客户端实例；调用方负责连接和释放。</returns>
    IMqttZeroClient CreateClient(string name);
}
