using MqttZero.Client.Transport;
using System.Net.WebSockets;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroWebSocketDuplexPipeTests
{
    [Fact(Timeout = 10_000)]
    public async Task SendFailureCompletesInboundReaderWithException()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        FaultingWebSocket webSocket = new();
        await using MqttZeroWebSocketDuplexPipe pipe = new(webSocket);

        await pipe.Output.WriteAsync("payload"u8.ToArray(), cancellationToken);
        await webSocket.SendAttempted.Task.WaitAsync(cancellationToken);

        await Assert.ThrowsAsync<IOException>(
            async () => await pipe.Input.ReadAsync(cancellationToken));
    }

    private sealed class FaultingWebSocket : WebSocket
    {
        private WebSocketState _state = WebSocketState.Open;

        public TaskCompletionSource SendAttempted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override WebSocketCloseStatus? CloseStatus => null;

        public override string? CloseStatusDescription => null;

        public override WebSocketState State => _state;

        public override string? SubProtocol => "mqtt";

        public override void Abort()
        {
            _state = WebSocketState.Aborted;
        }

        public override Task CloseAsync(
            WebSocketCloseStatus closeStatus,
            string? statusDescription,
            CancellationToken cancellationToken)
        {
            _state = WebSocketState.Closed;
            return Task.CompletedTask;
        }

        public override Task CloseOutputAsync(
            WebSocketCloseStatus closeStatus,
            string? statusDescription,
            CancellationToken cancellationToken)
        {
            _state = WebSocketState.CloseSent;
            return Task.CompletedTask;
        }

        public override void Dispose()
        {
            _state = WebSocketState.Closed;
        }

        public override Task<WebSocketReceiveResult> ReceiveAsync(
            ArraySegment<byte> buffer,
            CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public override async ValueTask<ValueWebSocketReceiveResult> ReceiveAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken)
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken)
                .ConfigureAwait(false);
            return default;
        }

        public override Task SendAsync(
            ArraySegment<byte> buffer,
            WebSocketMessageType messageType,
            bool endOfMessage,
            CancellationToken cancellationToken)
        {
            throw new NotSupportedException();
        }

        public override ValueTask SendAsync(
            ReadOnlyMemory<byte> buffer,
            WebSocketMessageType messageType,
            bool endOfMessage,
            CancellationToken cancellationToken)
        {
            SendAttempted.TrySetResult();
            return ValueTask.FromException(new IOException("send failed"));
        }
    }
}
