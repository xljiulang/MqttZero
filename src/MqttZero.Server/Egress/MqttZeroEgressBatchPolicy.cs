namespace MqttZero.Server.Egress;

/// <summary>
/// 解析大消息批次上限，并根据积压和实测 Flush 成本动态调整。
/// </summary>
internal sealed class MqttZeroEgressBatchPolicy
{
    private const int ConservativeMessages = 2;
    private const int ConservativeBytes = 256 * 1024;
    private const int AdaptiveMessages = 4;
    private const int AdaptiveBytes = 512 * 1024;
    private const int LargeMessageThreshold = 32 * 1024;
    private const int MinimumObservedFlushes = 16;
    private const int RequiredBacklogStreak = 4;
    private const int MinimumBacklogDepth = 4;
    private const long MaximumFastFlushMicroseconds = 1_500;
    private const long MaximumAcceptedFlushMicroseconds = 3_000;
    private const double EwmaWeight = 0.125;

    private int _backlogStreak;
    private double _flushEwmaMicroseconds;
    private long _lastFlushMicroseconds;
    private int _observedFlushes;
    private int _targetMessages = ConservativeMessages;

    /// <summary>
    /// 获取当前大消息目标批次条数。
    /// </summary>
    internal int TargetMessages
    {
        get
        {
            return _targetMessages;
        }
    }

    /// <summary>
    /// 获取已观察的大消息 Flush 次数。
    /// </summary>
    internal int ObservedFlushes
    {
        get
        {
            return _observedFlushes;
        }
    }

    /// <summary>
    /// 获取当前 Flush EWMA，单位为微秒。
    /// </summary>
    internal double FlushEwmaMicroseconds
    {
        get
        {
            return _flushEwmaMicroseconds;
        }
    }

    /// <summary>
    /// 获取升级为四消息批次的次数。
    /// </summary>
    internal int UpgradeCount { get; private set; }

    /// <summary>
    /// 获取降级为两消息批次的次数。
    /// </summary>
    internal int DowngradeCount { get; private set; }

    /// <summary>
    /// 判断编码长度是否属于大消息。
    /// </summary>
    /// <param name="encodedLength">编码长度。</param>
    /// <returns>大消息时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    internal static bool IsLarge(int encodedLength)
    {
        return encodedLength >= LargeMessageThreshold;
    }

    /// <summary>
    /// 解析本轮出站批次的字节数和消息数上限。
    /// </summary>
    /// <param name="encodedLength">首条消息的编码长度。</param>
    /// <param name="activeConnectionCount">当前活动连接数。</param>
    /// <param name="pendingDepth">当前 Pending 队列深度。</param>
    /// <param name="configuredBytes">调用方配置的字节上限。</param>
    /// <param name="configuredMessages">调用方配置的消息数上限。</param>
    /// <returns>实际使用的字节数和消息数上限。</returns>
    internal (int Bytes, int Messages) Resolve(
        int encodedLength,
        int activeConnectionCount,
        int pendingDepth,
        int configuredBytes,
        int configuredMessages)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(encodedLength);
        ArgumentOutOfRangeException.ThrowIfNegative(activeConnectionCount);
        ArgumentOutOfRangeException.ThrowIfNegative(pendingDepth);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(configuredBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(
            configuredMessages);

        if (!IsLarge(encodedLength) ||
            activeConnectionCount is > 0 and <= 2)
        {
            _backlogStreak = 0;
            return (configuredBytes, configuredMessages);
        }

        int configuredByBytes = configuredBytes / encodedLength;
        int configuredAllowed = Math.Min(
            configuredMessages,
            Math.Min(AdaptiveMessages, configuredByBytes));
        if (configuredAllowed <= 0)
        {
            return (configuredBytes, 1);
        }

        if (_targetMessages > configuredAllowed)
        {
            Downgrade(configuredAllowed);
        }

        if (pendingDepth >= MinimumBacklogDepth)
        {
            _backlogStreak++;
        }
        else
        {
            _backlogStreak = 0;
            if (_targetMessages > ConservativeMessages)
            {
                Downgrade(ConservativeMessages);
            }
        }

        if (_targetMessages == ConservativeMessages &&
            configuredAllowed >= AdaptiveMessages &&
            _observedFlushes >= MinimumObservedFlushes &&
            _backlogStreak >= RequiredBacklogStreak &&
            _flushEwmaMicroseconds <= MaximumFastFlushMicroseconds &&
            _lastFlushMicroseconds <= MaximumAcceptedFlushMicroseconds)
        {
            _targetMessages = AdaptiveMessages;
            UpgradeCount++;
        }

        int messages = Math.Min(_targetMessages, configuredAllowed);
        int bytes = Math.Min(
            configuredBytes,
            messages >= AdaptiveMessages
                ? AdaptiveBytes
                : ConservativeBytes);
        return (bytes, messages);
    }

    /// <summary>
    /// 记录一次大消息 Flush 耗时。
    /// </summary>
    /// <param name="elapsedMicroseconds">Flush 耗时，单位为微秒。</param>
    internal void ObserveFlush(long elapsedMicroseconds)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(
            elapsedMicroseconds);
        _observedFlushes++;
        _lastFlushMicroseconds = elapsedMicroseconds;
        _flushEwmaMicroseconds = _observedFlushes == 1
            ? elapsedMicroseconds
            : (_flushEwmaMicroseconds * (1 - EwmaWeight)) +
                (elapsedMicroseconds * EwmaWeight);

        if (_targetMessages > ConservativeMessages &&
            elapsedMicroseconds > MaximumAcceptedFlushMicroseconds)
        {
            Downgrade(ConservativeMessages);
        }
    }

    /// <summary>
    /// 记录一次 Flush 失败并恢复保守批次。
    /// </summary>
    internal void ObserveFailure()
    {
        if (_targetMessages > ConservativeMessages)
        {
            Downgrade(ConservativeMessages);
        }
    }

    /// <summary>
    /// 重置连接相关的动态状态。
    /// </summary>
    internal void Reset()
    {
        _backlogStreak = 0;
        _flushEwmaMicroseconds = 0;
        _lastFlushMicroseconds = 0;
        _observedFlushes = 0;
        _targetMessages = ConservativeMessages;
        UpgradeCount = 0;
        DowngradeCount = 0;
    }

    private void Downgrade(int targetMessages)
    {
        _targetMessages = targetMessages;
        _backlogStreak = 0;
        DowngradeCount++;
    }
}
