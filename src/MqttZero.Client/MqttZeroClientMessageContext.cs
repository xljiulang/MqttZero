using System.Buffers;
using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 订阅到的应用消息。
/// </summary>
public sealed class MqttZeroClientMessageContext
{
    /// <summary>
    /// 获取客户端注册名。
    /// </summary>
    public required string ClientName { get; init; }

    /// <summary>
    /// 获取客户端标识。
    /// </summary>
    public required string ClientId { get; init; }

    /// <summary>
    /// 获取主题名。
    /// </summary>
    public required string Topic { get; init; }

    /// <summary>
    /// 获取负载。该序列直接指向接收缓冲，只在 <see cref="IMqttZeroClientHandler.HandleAsync"/>
    /// 执行期间有效；需要跨消息持有时必须先复制（例如调用 <c>Payload.ToArray()</c>）。
    /// </summary>
    public required ReadOnlySequence<byte> Payload { get; init; }

    /// <summary>
    /// 获取投递的服务质量等级。
    /// </summary>
    public MqttQualityOfServiceLevel QualityOfService { get; init; }

    /// <summary>
    /// 获取是否为保留消息。
    /// </summary>
    public bool Retain { get; init; }

    /// <summary>
    /// 获取是否为重复投递。
    /// </summary>
    public bool Duplicate { get; init; }

    /// <summary>
    /// 获取用户属性。
    /// </summary>
    public IReadOnlyList<MqttUserProperty> UserProperties { get; init; } = [];

    /// <summary>
    /// 获取内容类型。
    /// </summary>
    public string? ContentType { get; init; }

    /// <summary>
    /// 获取响应主题。
    /// </summary>
    public string? ResponseTopic { get; init; }

    /// <summary>
    /// 获取关联数据。
    /// </summary>
    public ReadOnlyMemory<byte>? CorrelationData { get; init; }

    /// <summary>
    /// 获取挂在该投递上的订阅标识符。
    /// </summary>
    public IReadOnlyList<uint> SubscriptionIdentifiers { get; init; } = [];

    /// <summary>
    /// 获取收到消息的时间。
    /// </summary>
    public DateTimeOffset ReceivedAt { get; init; }
}
