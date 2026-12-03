using System.IO.Pipelines;
using MqttZero.Client.Transport;

namespace MqttZero.Client.Tests.Support;

internal sealed class AbortableTransport : IMqttZeroClientTransport
{
    private readonly MqttZeroTcpClientTransport _inner = new();
    private IDuplexPipe? _pipe;

    public bool HasPipe
    {
        get
        {
            return _pipe != null;
        }
    }

    public async ValueTask<IDuplexPipe> ConnectAsync(
        MqttZeroClientTransportContext context,
        CancellationToken cancellationToken)
    {
        _pipe = await _inner.ConnectAsync(context, cancellationToken).ConfigureAwait(false);
        return _pipe;
    }

    public async ValueTask AbortAsync()
    {
        if (_pipe is IAsyncDisposable disposable)
        {
            await disposable.DisposeAsync().ConfigureAwait(false);
        }
    }
}
