namespace MqttZero.Tests.AspNetCore;

/// <summary>
/// 串行执行使用全局 AppContext 开关的 Kestrel 池测试。
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class MqttZeroKestrelBufferPoolTestGroup
{
    /// <summary>
    /// 测试集合名称。
    /// </summary>
    public const string Name = "MqttZeroKestrelBufferPool";
}
