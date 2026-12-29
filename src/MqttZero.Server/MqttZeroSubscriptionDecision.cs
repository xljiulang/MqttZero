using MqttZero.Protocol;

namespace MqttZero.Server;

/// <summary>
/// 单条 SUBSCRIBE 的评估结果。
/// </summary>
internal readonly struct MqttZeroSubscriptionDecision
{
    /// <summary>
    /// 初始化 MqttZeroSubscriptionDecision 的新实例。
    /// </summary>
    /// <param name="outcome">outcome。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="existed">existed。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    private MqttZeroSubscriptionDecision(
        MqttZeroOperationOutcome outcome,
        MqttReasonCode reasonCode,
        bool existed,
        string? reasonString = null)
    {
        Outcome = outcome;
        ReasonCode = reasonCode;
        Existed = existed;
        ReasonString = reasonString;
    }

    /// <summary>
    /// 获取或设置 Outcome。
    /// </summary>
    public MqttZeroOperationOutcome Outcome { get; }

    /// <summary>
    /// 原因代码。
    /// </summary>
    public MqttReasonCode ReasonCode { get; }

    /// <summary>
    /// 可选原因字符串。
    /// </summary>
    public string? ReasonString { get; }

    /// <summary>
    /// 获取或设置 Existed。
    /// </summary>
    public bool Existed { get; }

    /// <summary>
    /// 获取或设置 CloseConnection。
    /// </summary>
    public bool CloseConnection
    {
        get
        {
            return Outcome == MqttZeroOperationOutcome.CloseConnection;
        }
    }

    /// <summary>
    /// 处理 Subscribed 的逻辑。
    /// </summary>
    /// <param name="existed">existed。</param>
    /// <param name="reasonCode">原因代码。</param>
    public static MqttZeroSubscriptionDecision Accepted(
        bool existed,
        MqttReasonCode reasonCode)
    {
        return new MqttZeroSubscriptionDecision(
            MqttZeroOperationOutcome.Accepted,
            reasonCode,
            existed);
    }

    /// <summary>
    /// 处理 Consumed 的逻辑。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    public static MqttZeroSubscriptionDecision Handled(
        MqttReasonCode reasonCode,
        string? reasonString = null)
    {
        return new MqttZeroSubscriptionDecision(
            MqttZeroOperationOutcome.Handled,
            reasonCode,
            false,
            reasonString);
    }

    /// <summary>
    /// 处理 QuotaExceeded 的逻辑。
    /// </summary>
    public static MqttZeroSubscriptionDecision Rejected()
    {
        return new MqttZeroSubscriptionDecision(
            MqttZeroOperationOutcome.Rejected,
            MqttReasonCode.QuotaExceeded,
            false);
    }

    /// <summary>
    /// 处理 Closed 的逻辑。
    /// </summary>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    public static MqttZeroSubscriptionDecision Close(
        MqttReasonCode reasonCode,
        string? reasonString = null)
    {
        return new MqttZeroSubscriptionDecision(
            MqttZeroOperationOutcome.CloseConnection,
            reasonCode,
            false,
            reasonString);
    }
}
