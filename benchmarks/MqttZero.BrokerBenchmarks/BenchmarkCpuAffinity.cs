namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// 描述 A/B 测量时 Broker 与负载进程的 CPU 集合。
/// </summary>
internal sealed record BenchmarkCpuAffinity(
    string? BrokerCpuSet,
    string? ClientCpuSet)
{
    private const string BrokerEnvironmentVariable = "BROKER_CPU_SET";
    private const string ClientEnvironmentVariable = "CLIENT_CPU_SET";

    /// <summary>
    /// 从环境变量创建 CPU 亲和性配置。
    /// </summary>
    /// <returns>解析后的 CPU 亲和性配置。</returns>
    internal static BenchmarkCpuAffinity FromEnvironment()
    {
        return Create(
            Environment.GetEnvironmentVariable(BrokerEnvironmentVariable),
            Environment.GetEnvironmentVariable(ClientEnvironmentVariable));
    }

    /// <summary>
    /// 创建并校验 CPU 亲和性配置。
    /// </summary>
    /// <param name="brokerCpuSet">Broker CPU 集合。</param>
    /// <param name="clientCpuSet">负载 CPU 集合。</param>
    /// <returns>解析后的 CPU 亲和性配置。</returns>
    internal static BenchmarkCpuAffinity Create(
        string? brokerCpuSet,
        string? clientCpuSet)
    {
        return new BenchmarkCpuAffinity(
            Normalize(brokerCpuSet, nameof(brokerCpuSet)),
            Normalize(clientCpuSet, nameof(clientCpuSet)));
    }

    /// <summary>
    /// 创建 Linux Broker 进程的启动前缀。
    /// </summary>
    /// <returns>未配置时为空；否则为 taskset 前缀。</returns>
    internal string[] CreateBrokerPrefix()
    {
        return BrokerCpuSet is null
            ? []
            : ["taskset", "-c", BrokerCpuSet, "dotnet"];
    }

    private static string? Normalize(string? value, string parameterName)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        value = value.Trim();
        foreach (string group in value.Split(','))
        {
            string[] bounds = group.Split('-');
            if (bounds.Length is < 1 or > 2 ||
                !TryParseCpu(bounds[0], out int start) ||
                (bounds.Length == 2 &&
                    (!TryParseCpu(bounds[1], out int end) ||
                     start > end)))
            {
                throw new ArgumentException(
                    "The CPU set must use the taskset list syntax, for example 0-1 or 0,2-3.",
                    parameterName);
            }
        }

        return value;
    }

    private static bool TryParseCpu(string value, out int cpu)
    {
        return int.TryParse(
                value,
                System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture,
                out cpu) &&
            cpu >= 0;
    }
}
