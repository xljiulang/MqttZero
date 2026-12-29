using MqttZero.Protocol;

namespace MqttZero.Server;

/// <summary>
/// 单条 UNSUBSCRIBE 的评估结果。
/// </summary>
internal readonly struct MqttZeroUnsubscriptionDecision
{
    /// <summary>
    /// 初始化 MqttZeroUnsubscriptionDecision 的新实例。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="changed">changed。</param>
    /// <param name="closeConnection">close连接。</param>
    private MqttZeroUnsubscriptionDecision(
        MqttReasonCode reasonCode,
        bool changed,
        bool closeConnection)
    {
        ReasonCode = reasonCode;
        Changed = changed;
        CloseConnection = closeConnection;
    }

    /// <summary>
    /// 原因代码。
    /// </summary>
    public MqttReasonCode ReasonCode { get; }

    /// <summary>
    /// 获取或设置 Changed。
    /// </summary>
    public bool Changed { get; }

    /// <summary>
    /// 关闭连接。
    /// </summary>
    public bool CloseConnection { get; }

    /// <summary>
    /// 处理 Unsubscribed 的逻辑。
    /// </summary>
    /// <param name="changed">changed。</param>
    public static MqttZeroUnsubscriptionDecision Accepted(bool changed)
    {
        return new MqttZeroUnsubscriptionDecision(
            changed
                ? MqttReasonCode.Success
                : MqttReasonCode.NoSubscriptionExisted,
            changed,
            false);
    }

    /// <summary>
    /// 处理 Consumed 的逻辑。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    public static MqttZeroUnsubscriptionDecision Handled(MqttReasonCode reasonCode)
    {
        return new MqttZeroUnsubscriptionDecision(reasonCode, false, false);
    }

    /// <summary>
    /// 处理 Closed 的逻辑。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    public static MqttZeroUnsubscriptionDecision Close(
        MqttReasonCode reasonCode)
    {
        return new MqttZeroUnsubscriptionDecision(reasonCode, false, true);
    }
}
