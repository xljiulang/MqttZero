using MqttZero.AspNetCore;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

namespace MqttZero.Tests.AspNetCore;

public sealed class MqttZeroAcceptedSocketOptionsTests
{
    [Fact]
    public void AppliesEveryOptionAndInvokesTheCallback()
    {
        using Socket socket = new(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);
        IPEndPoint remote = new(IPAddress.Loopback, 1234);
        Socket? configured = null;
        EndPoint? configuredRemote = null;
        MqttZeroAcceptedSocketOptions options = new()
        {
            NoDelay = false,
            KeepAlive = true,
            KeepAliveTime = TimeSpan.FromSeconds(30),
            KeepAliveInterval = TimeSpan.FromSeconds(5),
            KeepAliveRetryCount = 3,
            LingerState = new LingerOption(true, 1),
            ReuseAddress = true,
            Configure = (socket, endPoint) =>
            {
                configured = socket;
                configuredRemote = endPoint;
            }
        };

        options.Apply(socket, remote);

        Assert.False(socket.NoDelay);
        Assert.NotEqual(0, ReadSocketOption(
            socket,
            SocketOptionLevel.Socket,
            SocketOptionName.KeepAlive));
        Assert.Equal(
            30,
            ReadSocketOption(
                socket,
                SocketOptionLevel.Tcp,
                SocketOptionName.TcpKeepAliveTime));
        Assert.Equal(
            5,
            ReadSocketOption(
                socket,
                SocketOptionLevel.Tcp,
                SocketOptionName.TcpKeepAliveInterval));
        Assert.Equal(
            3,
            ReadSocketOption(
                socket,
                SocketOptionLevel.Tcp,
                SocketOptionName.TcpKeepAliveRetryCount));
        Assert.NotEqual(0, ReadSocketOption(
            socket,
            SocketOptionLevel.Socket,
            SocketOptionName.ReuseAddress));
        LingerOption? linger = socket.LingerState;
        Assert.NotNull(linger);
        Assert.True(linger.Enabled);
        Assert.Equal(1, linger.LingerTime);
        Assert.Same(socket, configured);
        Assert.Same(remote, configuredRemote);
    }

    private static int ReadSocketOption(
        Socket socket,
        SocketOptionLevel level,
        SocketOptionName name)
    {
        object? value = socket.GetSocketOption(level, name);
        Assert.NotNull(value);
        return Convert.ToInt32(value, CultureInfo.InvariantCulture);
    }

    [Fact]
    public void AppliesDualModeOnIpv6Sockets()
    {
        using Socket socket = new(
            AddressFamily.InterNetworkV6,
            SocketType.Stream,
            ProtocolType.Tcp);
        MqttZeroAcceptedSocketOptions options = new()
        {
            DualMode = false
        };

        options.Apply(socket, null);

        Assert.False(socket.DualMode);
    }

    [Fact]
    public void IgnoresDualModeOnIpv4Sockets()
    {
        using Socket socket = new(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);
        MqttZeroAcceptedSocketOptions options = new()
        {
            DualMode = false
        };

        options.Apply(socket, null);

        Assert.Equal(AddressFamily.InterNetwork, socket.AddressFamily);
    }

    [Fact]
    public void LeavesEverythingUntouchedWhenNoOptionIsSet()
    {
        using Socket socket = new(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);
        bool originalNoDelay = socket.NoDelay;
        MqttZeroAcceptedSocketOptions options = new();

        options.Apply(socket, null);

        Assert.Equal(originalNoDelay, socket.NoDelay);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RejectsNonPositiveKeepAliveDurations(bool useInterval)
    {
        using Socket socket = new(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);
        MqttZeroAcceptedSocketOptions options = useInterval
            ? new MqttZeroAcceptedSocketOptions
            {
                KeepAliveInterval = TimeSpan.Zero
            }
            : new MqttZeroAcceptedSocketOptions
            {
                KeepAliveTime = TimeSpan.FromSeconds(-1)
            };

        Assert.Throws<ArgumentOutOfRangeException>(
            () => options.Apply(socket, null));
    }
}
