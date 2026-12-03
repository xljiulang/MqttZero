namespace MqttZero.Protocol;

/// <summary>
/// 有序的用户属性名值对。
/// </summary>
public sealed class MqttUserProperty
{
    /// <summary>
    /// 初始化 MQTT 用户属性的新实例。
    /// </summary>
    /// <param name="name">The UTF-8 property name.</param>
    /// <param name="value">The UTF-8 property value.</param>
    /// <exception cref="ArgumentException">
    /// Thrown when a value is not valid MQTT UTF-8 or exceeds the protocol length limit.
    /// </exception>
    public MqttUserProperty(string name, string value)
    {
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(value);
        MqttZeroProtocolValidator.ValidateUtf8String(
            name,
            nameof(name));
        MqttZeroProtocolValidator.ValidateUtf8String(
            value,
            nameof(value));
        Name = name;
        Value = value;
    }

    /// <summary>
    /// 获取属性名称。
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// 获取属性值。
    /// </summary>
    public string Value { get; }

}
