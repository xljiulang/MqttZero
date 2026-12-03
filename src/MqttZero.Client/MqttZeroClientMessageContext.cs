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
    public MqttQualityOfServiceLevel QualityOfServiceLevel { get; init; }

    /// <summary>
    /// 获取是否为保留消息。
    /// </summary>
    public bool Retain { get; init; }

    /// <summary>
    /// 获取是否为重复投递。
    /// </summary>
    public bool Duplicate { get; init; }

    /// <summary>
    /// 获取随投递传递的 MQTT 5 属性；MQTT 3.1.1 下恒为共享的空属性实例。
    /// </summary>
    public MqttPublishProperties Properties { get; init; } = MqttPublishProperties.Empty;

    /// <summary>
    /// 获取挂在该投递上的订阅标识符。
    /// </summary>
    public IReadOnlyList<uint> SubscriptionIdentifiers { get; init; } = [];

    /// <summary>
    /// 获取收到消息的时间。
    /// </summary>
    public DateTimeOffset ReceivedAt { get; init; }
}
