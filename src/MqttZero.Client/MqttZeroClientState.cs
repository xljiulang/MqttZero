namespace MqttZero.Client;

/// <summary>
/// 客户端连接状态。
/// </summary>
public enum MqttZeroClientState
{
    /// <summary>未连接且不会自动连接。</summary>
    Disconnected = 0,

    /// <summary>正在建立连接。</summary>
    Connecting = 1,

    /// <summary>已连接。</summary>
    Connected = 2
}
