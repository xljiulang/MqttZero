namespace MqttZero.Server;

/// <summary>
/// Broker 内存与资源快照。
/// </summary>
internal sealed record MqttZeroBrokerMemorySnapshot(
    int RoutePlanAvailableCount,
    int RoutePlanInUseCount,
    long RoutePlanRetainedBytes,
    int SharedCursorCount,
    MqttZeroObjectPoolSnapshot ObjectPools,
    int PendingDeadlineCount);
