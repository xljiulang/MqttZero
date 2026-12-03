namespace MqttZero.Client;

/// <summary>
/// 断线重连参数。
/// </summary>
public sealed class MqttZeroClientReconnectOptions
{
    /// <summary>
    /// 获取或设置是否启用自动重连。
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// 获取或设置首次重连的等待时间。
    /// </summary>
    public TimeSpan InitialDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// 获取或设置重连等待时间的上限。
    /// </summary>
    public TimeSpan MaxDelay { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// 获取或设置每次重连的时间倍数。
    /// </summary>
    public double Multiplier { get; set; } = 2;

    /// <summary>
    /// 获取或设置会话未恢复时是否重新订阅。
    /// </summary>
    public bool Resubscribe { get; set; } = true;
}
