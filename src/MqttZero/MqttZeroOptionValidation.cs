namespace MqttZero;

/// <summary>
/// 配置项的通用范围校验。
/// </summary>
internal static class MqttZeroOptionValidation
{
    /// <summary>
    /// 校验整数配置为正数。
    /// </summary>
    /// <param name="value">值。</param>
    /// <param name="propertyName">属性名称。</param>
    public static void Positive(int value, string propertyName)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            value,
            propertyName);
    }

    /// <summary>
    /// 校验无符号整数配置为正数。
    /// </summary>
    /// <param name="value">值。</param>
    /// <param name="propertyName">属性名称。</param>
    public static void Positive(uint value, string propertyName)
    {
        ArgumentOutOfRangeException.ThrowIfZero(value, propertyName);
    }

    /// <summary>
    /// 校验长整数配置为正数。
    /// </summary>
    /// <param name="value">值。</param>
    /// <param name="propertyName">属性名称。</param>
    public static void Positive(long value, string propertyName)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            value,
            propertyName);
    }

    /// <summary>
    /// 校验时长配置为正数。
    /// </summary>
    /// <param name="value">值。</param>
    /// <param name="propertyName">属性名称。</param>
    public static void Positive(TimeSpan value, string propertyName)
    {
        if (value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                propertyName,
                value,
                $"{propertyName} must be positive.");
        }
    }

    /// <summary>
    /// 校验整数配置非负。
    /// </summary>
    /// <param name="value">值。</param>
    /// <param name="propertyName">属性名称。</param>
    public static void NonNegative(int value, string propertyName)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(
            value,
            propertyName);
    }
}
