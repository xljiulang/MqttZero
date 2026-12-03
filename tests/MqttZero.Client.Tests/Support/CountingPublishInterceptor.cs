using MqttZero.Client.Interceptors;

namespace MqttZero.Client.Tests.Support;

internal sealed class CountingPublishInterceptor : IMqttZeroClientPublishInterceptor
{
    private int _count;

    public int Count
    {
        get
        {
            return Volatile.Read(ref _count);
        }
    }

    public ValueTask<MqttZeroClientInterceptionResult> InterceptAsync(
        MqttZeroClientPublishContext context,
        CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _count);
        return ValueTask.FromResult(MqttZeroClientInterceptionResult.Continue);
    }
}
