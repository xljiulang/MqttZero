namespace MqttZero.Protocol;

/// <summary>
/// 描述一次 PUBLISH 编码的长度。
/// </summary>
internal readonly record struct MqttZeroPublishWritePlan(
    int EncodedLength,
    int HeaderLength,
    int PropertyLength,
    int RemainingLength);
