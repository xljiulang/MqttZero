using System.Text.Json.Serialization;

namespace MqttZero.BrokerBenchmarks;

[JsonSourceGenerationOptions(WriteIndented = false)]
[JsonSerializable(typeof(BrokerMemoryProbeSnapshot))]
[JsonSerializable(typeof(MqttZero.Server.Broker.MqttZeroFanoutDiagnosticsSnapshot))]
internal sealed partial class BrokerMemoryProbeJsonContext :
    JsonSerializerContext
{
}
