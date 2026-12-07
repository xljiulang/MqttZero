namespace MqttZero.Server.Clients;

/// <summary>
/// 描述一次 PUBLISH 在连接上的写入模式。
/// </summary>
internal enum MqttZeroPublishWriteMode
{
    /// <summary>
    /// Header 与 Payload 写入同一个目标 Span。
    /// </summary>
    WholePacketSpan,

    /// <summary>
    /// Header 预编码到小缓冲，Payload 按段写入目标。
    /// </summary>
    HeaderPlusSegments,

    /// <summary>
    /// 使用通用编码器逐段写入。
    /// </summary>
    FullEncode
}
