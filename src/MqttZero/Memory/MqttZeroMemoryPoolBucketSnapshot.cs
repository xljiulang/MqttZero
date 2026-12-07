namespace MqttZero.Memory;

/// <summary>
/// 单个尺寸桶的缓存快照。
/// </summary>
internal sealed record MqttZeroMemoryPoolBucketSnapshot(
    int BlockSize,
    int CachedCount,
    long CachedBytes);
