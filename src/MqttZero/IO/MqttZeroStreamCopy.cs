using System.Buffers;
using System.IO.Pipelines;

namespace MqttZero.IO;

/// <summary>
/// 把调用方拥有的 Stream 内容复制到 PipeWriter。
/// </summary>
internal static class MqttZeroStreamCopy
{
    private const int BufferSize = 16 * 1024;

    /// <summary>
    /// 使用共享数组池复制流内容，不关闭或释放源流。
    /// </summary>
    /// <param name="source">源流。</param>
    /// <param name="destination">目标管道写入器。</param>
    /// <param name="arrayPool">数组池。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步复制的任务。</returns>
    public static async ValueTask CopyToPipeAsync(
        Stream source,
        PipeWriter destination,
        ArrayPool<byte> arrayPool,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(arrayPool);
        byte[] buffer = arrayPool.Rent(BufferSize);
        try
        {
            while (true)
            {
                int read = await source
                    .ReadAsync(buffer, cancellationToken)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    return;
                }

                await destination
                    .WriteAsync(
                        buffer.AsMemory(0, read),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            arrayPool.Return(buffer);
        }
    }
}
