namespace MqttZero.Server.Broker;

/// <summary>
/// Broker 诊断配置使用的稳定公开开关名。
/// </summary>
public static class MqttZeroBrokerDiagnostics
{
    /// <summary>
    /// 启用 Broker Fanout 与 Egress 诊断的 AppContext 开关名。
    /// </summary>
    public const string FanoutAppContextSwitchName = "MqttZero.FanoutDiagnostics";
}
