namespace MqttZero.Client;

/// <summary>
/// 客户端连接状态。
/// </summary>
public enum MqttZeroClientState
{
    /// <summary>未连接且不会自动连接。</summary>
    Stopped = 0,

    /// <summary>正在建立连接。</summary>
    Connecting = 1,

    /// <summary>已连接。</summary>
    Connected = 2,

    /// <summary>连接断开，正在等待重连。</summary>
    Reconnecting = 3
}
