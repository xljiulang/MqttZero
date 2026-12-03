using MqttZero.Protocol;

namespace MqttZero.BrokerBenchmarks;

internal sealed class RawMqttClientOptions
{
    public string Host { get; set; } = "127.0.0.1";

    public int Port { get; set; }

    public string? ClientId { get; set; }

    public ushort KeepAliveSeconds { get; set; }

    /// <summary>
    /// 获取或设置连接使用的 MQTT 协议版本。
    /// </summary>
    public required MqttProtocolVersion ProtocolVersion { get; init; }

    /// <summary>
    /// 通过 NetworkStream 直接写出报文；仅用于 benchmark 传输层对照。
    /// </summary>
    public bool DirectWrite { get; set; }

    /// <summary>
    /// 获取是否记录客户端 QoS1 发布确认分段耗时。
    /// </summary>
    public bool TrackAcknowledgementTiming { get; set; }
}
