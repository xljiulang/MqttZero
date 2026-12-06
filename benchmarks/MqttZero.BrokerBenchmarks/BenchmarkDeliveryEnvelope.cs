using System.Buffers;
using System.Buffers.Binary;

namespace MqttZero.BrokerBenchmarks;

/// <summary>
/// Encodes a sequence number and publish timestamp into the benchmark payload prefix.
/// </summary>
internal static class BenchmarkDeliveryEnvelope
{
    public const int HeaderLength = 16;

    public static void Write(
        Span<byte> payload,
        long sequence,
        long publishTimestamp)
    {
        if (payload.Length < HeaderLength)
        {
            throw new ArgumentException(
                "The benchmark payload is smaller than the delivery envelope.",
                nameof(payload));
        }

        BinaryPrimitives.WriteInt64LittleEndian(
            payload,
            sequence);
        BinaryPrimitives.WriteInt64LittleEndian(
            payload[sizeof(long)..],
            publishTimestamp);
    }

    /// <summary>
    /// 写入按序号可独立校验的确定性 Payload 模式。
    /// </summary>
    /// <param name="payload">目标负载。</param>
    /// <param name="sequence">消息序号。</param>
    public static void WritePattern(
        Span<byte> payload,
        long sequence)
    {
        for (int index = HeaderLength;
            index < payload.Length;
            index++)
        {
            payload[index] = (byte)(sequence + index);
        }
    }

    public static bool TryRead(
        ReadOnlySpan<byte> payload,
        out long sequence,
        out long publishTimestamp)
    {
        if (payload.Length < HeaderLength)
        {
            sequence = 0;
            publishTimestamp = 0;
            return false;
        }

        sequence = BinaryPrimitives.ReadInt64LittleEndian(payload);
        publishTimestamp = BinaryPrimitives.ReadInt64LittleEndian(
            payload[sizeof(long)..]);
        return sequence > 0;
    }

    /// <summary>
    /// 验证确定性 Payload 模式是否属于指定序号。
    /// </summary>
    /// <param name="payload">接收到的负载。</param>
    /// <param name="sequence">负载头中的序号。</param>
    /// <returns>模式和长度均正确时为 <see langword="true"/>。</returns>
    public static bool ValidatePattern(
        ReadOnlySequence<byte> payload,
        long sequence)
    {
        ReadOnlySequence<byte> body = payload.Slice(HeaderLength);
        int index = HeaderLength;
        foreach (ReadOnlyMemory<byte> segment in body)
        {
            ReadOnlySpan<byte> bytes = segment.Span;
            for (int offset = 0; offset < bytes.Length; offset++)
            {
                if (bytes[offset] != (byte)(sequence + index))
                {
                    return false;
                }

                index++;
            }
        }

        return true;
    }
}
