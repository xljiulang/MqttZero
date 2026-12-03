using MqttZero.Protocol;

namespace MqttZero.Client;

/// <summary>
/// 客户端遗嘱消息。
/// </summary>
public sealed class MqttZeroClientWillOptions
{
    /// <summary>
    /// 获取或设置遗嘱主题。
    /// </summary>
    public required string Topic { get; init; }

    /// <summary>
    /// 获取或设置遗嘱负载。
    /// </summary>
    public ReadOnlyMemory<byte> Payload { get; init; }

    /// <summary>
    /// 获取或设置遗嘱的服务质量等级。
    /// </summary>
    public MqttQualityOfServiceLevel QualityOfServiceLevel { get; init; }

    /// <summary>
    /// 获取或设置遗嘱是否作为保留消息发布。
    /// </summary>
    public bool Retain { get; init; }

    /// <summary>
    /// 获取或设置遗嘱负载格式指示；仅 MQTT 5.0 使用。
    /// </summary>
    public MqttPayloadFormatIndicator? PayloadFormatIndicator { get; init; }

    /// <summary>
    /// 获取或设置遗嘱延迟发布的秒数；仅 MQTT 5.0 使用。
    /// </summary>
    public uint? DelayInterval { get; init; }

    /// <summary>
    /// 获取或设置遗嘱的消息过期秒数；仅 MQTT 5.0 使用。
    /// </summary>
    public uint? MessageExpiryInterval { get; init; }

    /// <summary>
    /// 获取或设置遗嘱内容类型；仅 MQTT 5.0 使用。
    /// </summary>
    public string? ContentType { get; init; }

    /// <summary>
    /// 获取或设置遗嘱响应主题；仅 MQTT 5.0 使用。
    /// </summary>
    public string? ResponseTopic { get; init; }

    /// <summary>
    /// 获取或设置遗嘱关联数据；仅 MQTT 5.0 使用。
    /// </summary>
    public ReadOnlyMemory<byte>? CorrelationData { get; init; }

    /// <summary>
    /// 获取或设置遗嘱用户属性；仅 MQTT 5.0 使用。
    /// </summary>
    public IReadOnlyList<MqttUserProperty> UserProperties { get; init; } = [];
}
