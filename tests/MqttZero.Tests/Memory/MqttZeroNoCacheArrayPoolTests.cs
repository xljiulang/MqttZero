using MqttZero.Server.Memory;

namespace MqttZero.Tests.Memory;

public sealed class MqttZeroNoCacheArrayPoolTests
{
    [Fact]
    public void ReturnRejectsNull()
    {
        Assert.Throws<ArgumentNullException>(
            () => MqttZeroNoCacheArrayPool.Instance.Return(null!));
    }

    [Fact]
    public void ReturnClearsArrayWhenRequested()
    {
        byte[] buffer = [1, 2, 3];

        MqttZeroNoCacheArrayPool.Instance.Return(
            buffer,
            clearArray: true);

        Assert.All(buffer, static value => Assert.Equal(0, value));
    }
}
