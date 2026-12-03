namespace MqttZero.Client;

/// <summary>
/// 一次订阅请求的确认结果集合。
/// </summary>
public sealed class MqttZeroClientSubscribeResult
{
    /// <summary>
    /// 获取按请求顺序排列的确认结果。
    /// </summary>
    public required IReadOnlyList<MqttZeroClientSubscribeReason> Reasons { get; init; }
}
