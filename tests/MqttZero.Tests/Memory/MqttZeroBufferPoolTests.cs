using MqttZero.Server;
using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Routing;
using MqttZero.Server.Sessions;
using MqttZero.Server.Memory;
using System.Buffers;
using System.Collections.Concurrent;

namespace MqttZero.Tests.Memory
{
    public sealed class MqttZeroBufferPoolTests
    {
        [Fact]
        public void RentAndReturnReusesBucketedBufferWithoutAllocation()
        {
            using MqttZeroBufferPool pool = new(1024 * 1024);
            byte[] warmup = pool.Rent(8192);
            pool.Return(warmup);

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int index = 0; index < 1000; index++)
            {
                byte[] buffer = pool.Rent(8192);
                pool.Return(buffer);
            }

            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Equal(0, allocated);
        }

        [Fact]
        public void PoolEnforcesRentedByteLimitAndRecoversAfterReturn()
        {
            using MqttZeroBufferPool pool = new(1024);
            byte[] first = pool.Rent(1024);
            Assert.True(pool.RentedBytes >= 1024);
            Assert.False(pool.TryRent(1, out _));

            pool.Return(first);

            Assert.Equal(0, pool.RentedBytes);
            Assert.True(pool.TryRent(1, out byte[] second));
            pool.Return(second);
        }

        [Fact]
        public void SnapshotSeparatesRentedAndCachedBytes()
        {
            using MqttZeroBufferPool pool = new(2048);
            byte[] buffer = pool.Rent(1024);
            MqttZeroBufferPoolSnapshot rented = pool.GetSnapshot();

            Assert.True(rented.RentedBytes >= 1024);
            Assert.Equal(0, rented.CachedBytes);
            Assert.Equal(rented.RentedBytes, rented.CommittedBytes);

            pool.Return(buffer);
            MqttZeroBufferPoolSnapshot cached = pool.GetSnapshot();

            Assert.Equal(0, cached.RentedBytes);
            Assert.True(cached.CachedBytes >= 1024);
            Assert.Equal(cached.CachedBytes, cached.CommittedBytes);
            Assert.InRange(cached.CommittedBytes, 0, 2048);
            Assert.Equal(
                cached.CachedBytes,
                cached.Buckets.Sum(static bucket => bucket.CachedBytes));
        }

        [Fact]
        public void LargeRequestReclaimsCachedSmallerBuffers()
        {
            using MqttZeroBufferPool pool = new(2048);
            byte[] cached = pool.Rent(1024);
            pool.Return(cached);

            Assert.Equal(1024, pool.GetSnapshot().CommittedBytes);

            Assert.True(pool.TryRent(2048, out byte[] large));
            Assert.Equal(2048, large.Length);
            Assert.InRange(
                pool.GetSnapshot().CommittedBytes,
                0,
                2048);

            pool.Return(large);
        }

        [Fact]
        public void ReclaimNeverTouchesRentedBuffers()
        {
            using MqttZeroBufferPool pool = new(2048);
            byte[] rented = pool.Rent(1024);
            byte[] cached = pool.Rent(256);
            pool.Return(cached);

            Assert.False(pool.TryRent(2048, out byte[] unavailable));
            Assert.Empty(unavailable);
            Assert.InRange(
                pool.GetSnapshot().CommittedBytes,
                0,
                2048);

            pool.Return(rented);
            Assert.True(pool.TryRent(2048, out byte[] large));
            pool.Return(large);
        }

        [Fact]
        public void ExhaustionReportsTheReturnGenerationItObserved()
        {
            using MqttZeroBufferPool pool = new(1024);
            byte[] buffer = pool.Rent(1024);

            MqttZeroBufferPoolExhaustedException failure =
                Assert.Throws<MqttZeroBufferPoolExhaustedException>(
                    () => pool.Rent(1024));

            Assert.Equal(1024, failure.RequiredBytes);
            Assert.True(failure.ReturnGeneration >= 0);
            pool.Return(buffer);
        }

        [Fact(Timeout = 5_000)]
        public async Task WaitReturnsWhenReleasePrecededWaitRegistration()
        {
            using MqttZeroBufferPool pool = new(1024);
            byte[] buffer = pool.Rent(1024);
            MqttZeroBufferPoolExhaustedException failure =
                Assert.Throws<MqttZeroBufferPoolExhaustedException>(
                    () => pool.Rent(1024));

            pool.Return(buffer);

            await pool.WaitForCapacityAsync(
                failure.ReturnGeneration,
                TestContext.Current.CancellationToken);

            Assert.True(pool.TryRent(1024, out byte[] replacement));
            pool.Return(replacement);
        }

        [Fact(Timeout = 5_000)]
        public async Task WaitStillBlocksWithoutRelease()
        {
            using MqttZeroBufferPool pool = new(1024);
            byte[] buffer = pool.Rent(1024);
            MqttZeroBufferPoolExhaustedException failure =
                Assert.Throws<MqttZeroBufferPoolExhaustedException>(
                    () => pool.Rent(1024));

            Task wait = pool.WaitForCapacityAsync(
                failure.ReturnGeneration,
                TestContext.Current.CancellationToken).AsTask();
            await Task.Delay(
                TimeSpan.FromMilliseconds(50),
                TestContext.Current.CancellationToken);

            Assert.False(wait.IsCompleted);
            pool.Return(buffer);
            await wait.WaitAsync(
                TimeSpan.FromSeconds(2),
                TestContext.Current.CancellationToken);
        }

        [Fact]
        public void FailedMessageLeaseDoesNotLeakEarlierBuffers()
        {
            using MqttZeroBufferPool pool = new(512);

            Assert.ThrowsAny<InvalidOperationException>(() =>
                MqttZeroMessageLease.CopyFrom(
                    new System.Buffers.ReadOnlySequence<byte>("topic"u8.ToArray()),
                    System.Buffers.ReadOnlySequence<byte>.Empty,
                    new System.Buffers.ReadOnlySequence<byte>(new byte[1024]),
                    MqttQualityOfServiceLevel.AtMostOnce,
                    false,
                    null,
                    null,
                    pool));

            Assert.Equal(0, pool.RentedBytes);
        }

        [Fact]
        public async Task WaitForCapacityCompletesAfterBufferIsReturned()
        {
            using MqttZeroBufferPool pool = new(1024);
            byte[] buffer = pool.Rent(1024);
            Task wait = pool.WaitForCapacityAsync(
                TestContext.Current.CancellationToken).AsTask();

            Assert.False(wait.IsCompleted);
            pool.Return(buffer);

            await wait.WaitAsync(
                TimeSpan.FromSeconds(2),
                TestContext.Current.CancellationToken);
        }

        [Fact]
        public async Task WaitForCapacityHonorsCancellation()
        {
            using MqttZeroBufferPool pool = new(1024);
            byte[] buffer = pool.Rent(1024);
            using CancellationTokenSource cancellation = new();
            Task wait = pool.WaitForCapacityAsync(cancellation.Token).AsTask();
            cancellation.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                async () => await wait);
            pool.Return(buffer);
        }

        [Fact(Timeout = 5_000)]
        public async Task WaitForCapacityIgnoresHistoricalReturnSignals()
        {
            using MqttZeroBufferPool pool = new(1024);
            byte[] buffer = pool.Rent(1024);
            pool.Return(buffer);

            buffer = pool.Rent(1024);
            Task wait = pool.WaitForCapacityAsync(
                TestContext.Current.CancellationToken).AsTask();
            await Task.Delay(
                TimeSpan.FromMilliseconds(50),
                TestContext.Current.CancellationToken);

            Assert.False(wait.IsCompleted);
            pool.Return(buffer);
            await wait.WaitAsync(
                TimeSpan.FromSeconds(2),
                TestContext.Current.CancellationToken);
        }

        [Fact]
        public void CachedBufferCanBeReusedAtCommittedLimit()
        {
            using MqttZeroBufferPool pool = new(1280);
            byte[] cached = pool.Rent(256);
            pool.Return(cached);
            byte[] held = pool.Rent(1024);

            Assert.True(pool.TryRent(256, out byte[] reused));
            Assert.Equal(256, reused.Length);
            Assert.False(pool.TryRent(256, out byte[] unavailable));
            Assert.Empty(unavailable);

            pool.Return(reused);
            pool.Return(held);
        }

        [Fact]
        public void ReturnEmptyBufferAndDisposeAreSafe()
        {
            MqttZeroBufferPool pool = new(1024);

            pool.Return([]);
            pool.Dispose();
            pool.Dispose();

            Assert.Throws<ObjectDisposedException>(() => pool.Rent(1));
        }

        [Fact(Timeout = 10_000)]
        public void ConcurrentReturnsDuringDisposeDoNotRemainCached()
        {
            const int bufferCount = 64;
            TrackingArrayPool source = new();
            MqttZeroBufferPool pool = new(
                maximumBytes: 1024 * 1024,
                source);
            byte[][] buffers = Enumerable.Range(0, bufferCount)
                .Select(_ => pool.Rent(256))
                .ToArray();
            using Barrier barrier = new(bufferCount + 2);
            ConcurrentQueue<Exception> failures = new();
            Thread[] workers = buffers
                .Select(buffer => new Thread(() =>
                {
                    try
                    {
                        barrier.SignalAndWait(
                            TestContext.Current.CancellationToken);
                        pool.Return(buffer);
                    }
                    catch (Exception exception)
                    {
                        failures.Enqueue(exception);
                    }
                }))
                .ToArray();
            Thread disposing = new(() =>
            {
                try
                {
                    barrier.SignalAndWait(
                        TestContext.Current.CancellationToken);
                    pool.Dispose();
                }
                catch (Exception exception)
                {
                    failures.Enqueue(exception);
                }
            });

            foreach (Thread worker in workers)
            {
                worker.Start();
            }

            disposing.Start();
            barrier.SignalAndWait(TestContext.Current.CancellationToken);
            foreach (Thread worker in workers)
            {
                worker.Join();
            }

            disposing.Join();
            MqttZeroBufferPoolSnapshot snapshot = pool.GetSnapshot();
            Assert.Empty(failures);
            Assert.Equal(0, snapshot.CachedBytes);
            Assert.Equal(0, snapshot.CommittedBytes);
            Assert.Equal(bufferCount, source.ReturnedCount);
        }

        private sealed class TrackingArrayPool : ArrayPool<byte>
        {
            private int _returnedCount;

            public int ReturnedCount
            {
                get
                {
                    return Volatile.Read(ref _returnedCount);
                }
            }

            public override byte[] Rent(int minimumLength)
            {
                return new byte[minimumLength];
            }

            public override void Return(
                byte[] array,
                bool clearArray = false)
            {
                ArgumentNullException.ThrowIfNull(array);
                if (clearArray)
                {
                    Array.Clear(array);
                }

                Interlocked.Increment(ref _returnedCount);
            }
        }
    }
}
