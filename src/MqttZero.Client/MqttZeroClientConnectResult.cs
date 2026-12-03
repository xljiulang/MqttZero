using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 成功连接后由 Broker 协商得到的 CONNACK 快照。
/// </summary>
public sealed class MqttZeroClientConnectResult
{
    /// <summary>获取 Broker 是否恢复了已有会话。</summary>
    public required bool SessionPresent { get; init; }

    /// <summary>获取 Broker 支持的最大服务质量等级。</summary>
    public required MqttQualityOfServiceLevel MaximumQoS { get; init; }

    /// <summary>获取 Broker 允许的出站 QoS 1/2 并发上限。</summary>
    public required ushort ReceiveMaximum { get; init; }

    /// <summary>获取 Broker 接受的最大报文字节数。</summary>
    public required uint MaximumPacketSize { get; init; }

    /// <summary>获取 Broker 是否支持保留消息。</summary>
    public required bool RetainAvailable { get; init; }

    /// <summary>获取 Broker 是否支持通配符订阅。</summary>
    public required bool WildcardSubscriptionAvailable { get; init; }

    /// <summary>获取 Broker 是否支持订阅标识符。</summary>
    public required bool SubscriptionIdentifiersAvailable { get; init; }

    /// <summary>获取 Broker 是否支持共享订阅。</summary>
    public required bool SharedSubscriptionAvailable { get; init; }

    /// <summary>获取 Broker 允许的出站主题别名上限。</summary>
    public required ushort TopicAliasMaximum { get; init; }

    /// <summary>获取 Broker 覆盖的会话过期时间。</summary>
    public required uint? SessionExpiryInterval { get; init; }

    /// <summary>获取 Broker 覆盖的保活间隔。</summary>
    public required ushort? ServerKeepAlive { get; init; }

    /// <summary>获取 Broker 分配的客户端标识。</summary>
    public required string? AssignedClientIdentifier { get; init; }

    /// <summary>获取 Broker 提供的备用服务端引用。</summary>
    public required string? ServerReference { get; init; }

    /// <summary>获取 Broker 返回的响应信息。</summary>
    public required string? ResponseInformation { get; init; }

    /// <summary>获取 CONNACK 原因字符串。</summary>
    public required string? ReasonString { get; init; }

    /// <summary>获取 Broker 选择的增强认证方法。</summary>
    public required string? AuthenticationMethod { get; init; }

    /// <summary>获取 CONNACK 携带的增强认证数据快照。</summary>
    public required ReadOnlyMemory<byte>? AuthenticationData { get; init; }

    /// <summary>获取 CONNACK 用户属性快照。</summary>
    public required IReadOnlyList<MqttUserProperty> UserProperties { get; init; }
}
