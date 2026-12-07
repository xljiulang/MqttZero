using MqttZero.Memory;
using System.Buffers;
using System.IO.Pipelines;
using System.Net.WebSockets;

namespace MqttZero.Client.Transport;

/// <summary>
/// 把 WebSocket 消息映射为字节流双工管道。
/// </summary>
internal sealed class MqttZeroWebSocketDuplexPipe : IDuplexPipe, IAsyncDisposable
{
    private const int ReceiveBufferSize = 16 * 1024;

    private readonly WebSocket _webSocket;
    private readonly Pipe _inbound = new();
    private readonly Pipe _outbound = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly Task _receiveTask;
    private readonly Task _sendTask;
    private bool _disposed;
    private int _inboundCompleted;

    /// <summary>
    /// 把 WebSocket 消息映射为字节流双工管道。
    /// </summary>
    public MqttZeroWebSocketDuplexPipe(WebSocket webSocket)
    {
        _webSocket = webSocket;
        _receiveTask = Task.Run(ReceiveLoopAsync);
        _sendTask = Task.Run(SendLoopAsync);
    }

    /// <summary>
    /// 获取入站管道读取端。
    /// </summary>
    public PipeReader Input
    {
        get
        {
            return _inbound.Reader;
        }
    }

    /// <summary>
    /// 获取出站管道写入端。
    /// </summary>
    public PipeWriter Output
    {
        get
        {
            return _outbound.Writer;
        }
    }

    /// <summary>
    /// 释放管道与底层传输。
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _lifetime.Cancel();
        try
        {
            _webSocket.Abort();
        }
        catch (ObjectDisposedException)
        {
        }

        await AwaitQuietlyAsync(_receiveTask).ConfigureAwait(false);
        await AwaitQuietlyAsync(_sendTask).ConfigureAwait(false);
        _webSocket.Dispose();
        _lifetime.Dispose();
    }

    /// <summary>
    /// 等待任务结束并忽略连接类异常。
    /// </summary>
    private static async Task AwaitQuietlyAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception exception) when (
            exception is OperationCanceledException or WebSocketException or
                ObjectDisposedException or IOException)
        {
        }
    }

    /// <summary>
    /// 把 WebSocket 消息写入入站管道。
    /// </summary>
    private async Task ReceiveLoopAsync()
    {
        byte[] buffer = MqttZeroMemoryPool.Shared.RentArray(ReceiveBufferSize);
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                ValueWebSocketReceiveResult result = await _webSocket
                    .ReceiveAsync(buffer.AsMemory(), _lifetime.Token)
                    .ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    break;
                }

                if (result.Count > 0)
                {
                    _inbound.Writer.Write(buffer.AsSpan(0, result.Count));
                }

                if (result.EndOfMessage)
                {
                    FlushResult flush = await _inbound.Writer
                        .FlushAsync(_lifetime.Token)
                        .ConfigureAwait(false);
                    if (flush.IsCompleted)
                    {
                        break;
                    }
                }
            }
        }
        finally
        {
            MqttZeroMemoryPool.Shared.Return(buffer);
            CompleteInbound(null);
        }
    }

    /// <summary>
    /// 把出站管道字节发送为二进制帧。
    /// </summary>
    private async Task SendLoopAsync()
    {
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                ReadResult result = await _outbound.Reader
                    .ReadAsync(_lifetime.Token)
                    .ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;
                if (buffer.Length > 0)
                {
                    foreach (ReadOnlyMemory<byte> segment in buffer)
                    {
                        await _webSocket.SendAsync(
                            segment,
                            WebSocketMessageType.Binary,
                            endOfMessage: false,
                            _lifetime.Token).ConfigureAwait(false);
                    }

                    await _webSocket.SendAsync(
                        ReadOnlyMemory<byte>.Empty,
                        WebSocketMessageType.Binary,
                        endOfMessage: true,
                        _lifetime.Token).ConfigureAwait(false);
                }

                _outbound.Reader.AdvanceTo(buffer.End);
                if (result.IsCompleted)
                {
                    break;
                }
            }
        }
        catch (Exception exception) when (
            exception is not OperationCanceledException)
        {
            CompleteInbound(exception);
            _lifetime.Cancel();
            try
            {
                _webSocket.Abort();
            }
            catch (ObjectDisposedException)
            {
            }

            throw;
        }
        finally
        {
            await _outbound.Reader.CompleteAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 仅完成一次入站管道。
    /// </summary>
    private void CompleteInbound(Exception? exception)
    {
        if (Interlocked.Exchange(ref _inboundCompleted, 1) == 0)
        {
            _inbound.Writer.Complete(exception);
        }
    }
}
