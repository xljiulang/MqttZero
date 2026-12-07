namespace MqttZero.Server.Clients;

/// <summary>
/// 描述一次 PUBLISH 在连接上的写入模式。
/// </summary>
internal enum MqttZeroPublishWriteMode
{
    /// <summary>
    /// 整个报文写入一个连续 Span：一次 GetSpan、一次 Advance。
    /// </summary>
    SingleSpan,

    /// <summary>
    /// Header 预编码到 scratch 后整块写入，Payload 按段写入。
    /// </summary>
    HeaderThenPayload,

    /// <summary>
    /// 通用编码器逐段写入 fixed header、topic、properties 与 payload。
    /// </summary>
    StreamingEncode
}
