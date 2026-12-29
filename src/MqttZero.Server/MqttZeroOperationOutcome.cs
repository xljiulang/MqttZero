namespace MqttZero.Server;

/// <summary>
/// 单条 MQTT 操作的处理结果。
/// </summary>
internal enum MqttZeroOperationOutcome
{
    /// <summary>操作被接受并应用。</summary>
    Accepted,

    /// <summary>拦截器已接管，框架不再执行默认处理。</summary>
    Handled,

    /// <summary>操作被拒绝。</summary>
    Rejected,

    /// <summary>操作要求关闭连接。</summary>
    CloseConnection
}
