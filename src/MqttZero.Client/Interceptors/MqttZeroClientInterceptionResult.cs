using MqttZero.Protocol;

namespace MqttZero.Client.Interceptors;

/// <summary>
/// 拦截结果。
/// </summary>
public readonly struct MqttZeroClientInterceptionResult
{
    /// <summary>
    /// 创建拒绝结果之外的默认值。
    /// </summary>
    private MqttZeroClientInterceptionResult(bool isRejected, MqttReasonCode reasonCode, string? reasonString)
    {
        IsRejected = isRejected;
        ReasonCode = reasonCode;
        ReasonString = reasonString;
    }

    /// <summary>
    /// 获取允许继续的拦截结果。
    /// </summary>
    public static MqttZeroClientInterceptionResult Continue
    {
        get
        {
            return default;
        }
    }

    /// <summary>
    /// 获取是否拒绝该操作。
    /// </summary>
    public bool IsRejected { get; }

    /// <summary>
    /// 获取拒绝原因码。
    /// </summary>
    public MqttReasonCode ReasonCode { get; }

    /// <summary>
    /// 获取拒绝原因字符串。
    /// </summary>
    public string? ReasonString { get; }

    /// <summary>
    /// 创建一个拒绝结果。
    /// </summary>
    /// <param name="reasonCode">拒绝原因码。</param>
    /// <param name="reasonString">拒绝原因字符串。</param>
    /// <returns>拒绝结果。</returns>
    public static MqttZeroClientInterceptionResult Reject(
        MqttReasonCode reasonCode = MqttReasonCode.NotAuthorized,
        string? reasonString = null)
    {
        return new MqttZeroClientInterceptionResult(true, reasonCode, reasonString);
    }
}
