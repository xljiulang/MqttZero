namespace MqttZero.Memory;

/// <summary>
/// 内存池的租出、缓存与提交字节快照。
/// </summary>
internal sealed record MqttZeroMemoryPoolSnapshot(
    long RentedBytes,
    long CachedBytes,
    long CommittedBytes,
    MqttZeroMemoryPoolBucketSnapshot[] Buckets);
