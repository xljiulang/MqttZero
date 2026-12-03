namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 基准对照 Broker 列表的解析。
/// </summary>
internal static class BenchmarkBrokerList
{
    /// <summary>
    /// 默认参与对照的 Broker。
    /// </summary>
    public static string[] Default { get; } = ["mqttzero", "mqttnet"];

    /// <summary>
    /// 解析逗号分隔的 Broker 列表。
    /// </summary>
    /// <param name="value">逗号分隔的 Broker 名；为空时使用默认值。</param>
    /// <returns>Broker 名数组。</returns>
    public static string[] Parse(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return [.. Default];
        }

        string[] brokers = value.Split(
            ',',
            StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (brokers.Length == 0)
        {
            throw new ArgumentException(
                "The broker list cannot be empty.",
                nameof(value));
        }

        foreach (string broker in brokers)
        {
            if (broker is not ("mqttzero" or "mqttnet" or "touchsocket"))
            {
                throw new ArgumentException(
                    $"Unknown broker '{broker}'. Supported: mqttzero, mqttnet, touchsocket.",
                    nameof(value));
            }
        }

        return brokers;
    }
}
