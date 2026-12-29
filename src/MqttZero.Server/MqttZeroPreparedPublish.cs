using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Interceptors;

using MqttZero.Server.Memory;

namespace MqttZero.Server;

/// <summary>
/// 通过拦截器后等待分发的发布。
/// </summary>
internal readonly struct MqttZeroPreparedPublish
{
    /// <summary>
    /// 初始化 MqttZeroPreparedPublish 的新实例。
    /// </summary>
    /// <param name="lease">租约。</param>
    /// <param name="result">结果。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="usesSourceLease">uses来源租约。</param>
    /// <param name="reasonString">可选原因字符串。</param>
    /// <param name="expired">发布是否已过期。</param>
    public MqttZeroPreparedPublish(
        MqttZeroMessageLease? lease,
        MqttZeroInterceptionResult result,
        MqttReasonCode reasonCode,
        bool usesSourceLease,
        string? reasonString = null,
        bool expired = false)
    {
        Lease = lease;
        Result = result;
        ReasonCode = reasonCode;
        UsesSourceLease = usesSourceLease;
        ReasonString = reasonString;
        Expired = expired;
    }

    /// <summary>
    /// 租约。
    /// </summary>
    public MqttZeroMessageLease? Lease { get; }

    /// <summary>
    /// 结果。
    /// </summary>
    public MqttZeroInterceptionResult Result { get; }

    /// <summary>
    /// 原因代码。
    /// </summary>
    public MqttReasonCode ReasonCode { get; }

    /// <summary>
    /// 可选原因字符串。
    /// </summary>
    public string? ReasonString { get; }

    /// <summary>
    /// Uses来源租约。
    /// </summary>
    public bool UsesSourceLease { get; }

    /// <summary>
    /// 发布是否已过期。
    /// </summary>
    public bool Expired { get; }
}
