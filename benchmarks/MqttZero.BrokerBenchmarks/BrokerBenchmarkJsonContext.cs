using System.Text.Json.Serialization;

namespace MqttZero.BrokerBenchmarks;

[JsonSourceGenerationOptions(WriteIndented = true)]
[JsonSerializable(typeof(BenchmarkReport))]
[JsonSerializable(typeof(BrokerAbReport))]
[JsonSerializable(typeof(BrokerBenchmarkResult))]
[JsonSerializable(typeof(KestrelPoolBenchmarkResult))]
[JsonSerializable(typeof(MemoryBenchmarkResult))]
[JsonSerializable(typeof(
    MqttZero.Server.MqttZeroObjectPoolSnapshot))]
[JsonSerializable(typeof(OutboundBenchmarkResult))]
[JsonSerializable(typeof(SingleSubscriberRttResult))]
internal sealed partial class BrokerBenchmarkJsonContext :
    JsonSerializerContext
{
}
