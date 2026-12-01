namespace MqttZero.BrokerBenchmarks;

internal sealed class RawMqttClientOptions
{
    public string Host { get; set; } = "127.0.0.1";

    public int Port { get; set; }

    public string? ClientId { get; set; }

    public ushort KeepAliveSeconds { get; set; }

    /// <summary>
    /// 通过 NetworkStream 直接写出报文；仅用于 benchmark 传输层对照。
    /// </summary>
    public bool DirectWrite { get; set; }
}
