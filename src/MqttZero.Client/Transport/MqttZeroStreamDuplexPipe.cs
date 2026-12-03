using System.IO.Pipelines;

namespace MqttZero.Client.Transport;

/// <summary>
/// 把一条流包装为 MQTT 客户端使用的双工管道。
/// </summary>
internal sealed class MqttZeroStreamDuplexPipe : IDuplexPipe, IAsyncDisposable
{
    private readonly Stream _stream;
    private bool _disposed;

    /// <summary>
    /// 把一条流包装为 MQTT 客户端使用的双工管道。
    /// </summary>
    public MqttZeroStreamDuplexPipe(Stream stream)
    {
        _stream = stream;
        Input = PipeReader.Create(stream);
        Output = PipeWriter.Create(stream);
    }

    /// <summary>
    /// 获取入站管道读取端。
    /// </summary>
    public PipeReader Input { get; }

    /// <summary>
    /// 获取出站管道写入端。
    /// </summary>
    public PipeWriter Output { get; }

    /// <summary>
    /// 释放管道与底层传输。
    /// </summary>
    public ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return ValueTask.CompletedTask;
        }

        _disposed = true;
        Input.CancelPendingRead();
        Output.CancelPendingFlush();
        return _stream.DisposeAsync();
    }
}
