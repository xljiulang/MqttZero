namespace MqttZero.Server.Scheduling;

/// <summary>
/// 记录诊断消息在出站流水线各边界的 ordinal 顺序。
/// </summary>
internal sealed class MqttZeroOrderingDiagnostics
{
    private readonly object _gate = new();
    private readonly long[] _lastOrdinals =
        new long[Enum.GetValues<MqttZeroOrderingBoundary>().Length];
    private MqttZeroOrderingAnomaly? _firstAnomaly;

    /// <summary>
    /// 初始化指定所有者的顺序诊断。
    /// </summary>
    /// <param name="owner">连接或会话标识。</param>
    internal MqttZeroOrderingDiagnostics(string owner)
    {
        Owner = owner ?? throw new ArgumentNullException(nameof(owner));
    }

    /// <summary>
    /// 获取诊断所有者标识。
    /// </summary>
    internal string Owner { get; }

    /// <summary>
    /// 获取首个顺序异常；没有异常时为空。
    /// </summary>
    internal MqttZeroOrderingAnomaly? FirstAnomaly
    {
        get
        {
            lock (_gate)
            {
                return _firstAnomaly;
            }
        }
    }

    /// <summary>
    /// 观察一个边界上的消息 ordinal。
    /// </summary>
    /// <param name="boundary">流水线边界。</param>
    /// <param name="ordinal">消息 ordinal；零表示非诊断消息。</param>
    internal void Observe(
        MqttZeroOrderingBoundary boundary,
        long ordinal)
    {
        if (ordinal <= 0)
        {
            return;
        }

        lock (_gate)
        {
            ref long previous = ref _lastOrdinals[(int)boundary];
            if (ordinal <= previous)
            {
                if (_firstAnomaly == null)
                {
                    _firstAnomaly = new(
                        Owner,
                        boundary,
                        previous,
                        ordinal);
                    Console.Error.WriteLine(
                        FormattableString.Invariant(
                            $"ORDER_DIAG owner={Owner} boundary={boundary} previous={previous} current={ordinal}"));
                }

                return;
            }

            previous = ordinal;
        }
    }
}
