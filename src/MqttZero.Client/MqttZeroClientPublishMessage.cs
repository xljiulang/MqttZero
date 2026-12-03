using MqttZero.Protocol;
using System.Buffers;

namespace MqttZero.Client;

/// <summary>
/// 一条待发布的应用消息。
/// </summary>
public sealed class MqttZeroClientPublishMessage
{
    /// <summary>
    /// 获取或设置主题名。
    /// </summary>
    public required string Topic { get; init; }

    /// <summary>
    /// 获取或设置负载；多段序列会按原样编码，不做合并复制。
    /// </summary>
    public ReadOnlySequence<byte> Payload { get; init; }

    /// <summary>
    /// 获取或设置服务质量等级。
    /// </summary>
    public MqttQualityOfServiceLevel QualityOfService { get; init; }

    /// <summary>
    /// 获取或设置是否作为保留消息发布。
    /// </summary>
    public bool Retain { get; init; }

    /// <summary>
    /// 获取或设置负载格式指示；仅 MQTT 5.0 使用。
    /// </summary>
    public MqttPayloadFormatIndicator? PayloadFormatIndicator { get; init; }

    /// <summary>
    /// 获取或设置消息过期秒数；仅 MQTT 5.0 使用。
    /// </summary>
    public uint? MessageExpiryInterval { get; init; }

    /// <summary>
    /// 获取或设置内容类型；仅 MQTT 5.0 使用。
    /// </summary>
    public string? ContentType { get; init; }

    /// <summary>
    /// 获取或设置响应主题；仅 MQTT 5.0 使用。
    /// </summary>
    public string? ResponseTopic { get; init; }

    /// <summary>
    /// 获取或设置关联数据；仅 MQTT 5.0 使用。
    /// </summary>
    public ReadOnlyMemory<byte>? CorrelationData { get; init; }

    /// <summary>
    /// 获取或设置用户属性；仅 MQTT 5.0 使用。
    /// </summary>
    public IReadOnlyList<MqttUserProperty> UserProperties { get; init; } = [];
}
