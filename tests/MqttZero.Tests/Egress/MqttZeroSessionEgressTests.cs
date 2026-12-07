using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server;
using MqttZero.Server.Clients;
using MqttZero.Server.Egress;
using MqttZero.Server.Observers;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using System.IO.Pipelines;
using System.Net;

using MqttZero.Server.Memory;

namespace MqttZero.Tests.Egress;

public sealed class MqttZeroSessionEgressTests
{
    [Fact(Timeout = 5_000)]
    public async Task SignalWithoutPendingDataRecordsEmptyDrain()
    {
        await using MqttZeroEventLoop shard = new(0, 32);
        MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);
        await using MqttZeroEgressScheduler scheduler = new(
            shard,
            diagnostics);
        Pipe output = new();
        await using MqttZeroClientConnection connection = new(
            output.Writer,
            new IPEndPoint(IPAddress.Loopback, 0),
            false,
            false,
            0,
            32,
            1024 * 1024,
            TimeProvider.System, MqttProtocolVersion.V500);
        MqttZeroSessionState session = new("receiver");
        MqttZeroSessionEgressServices services = new(
            new MqttZeroOptions(),
            TimeProvider.System,
            diagnostics,
            messageStoreEnabled: false,
            () => 1,
            (_, _, _) => ValueTask.CompletedTask,
            (_, _, _, _) => ValueTask.CompletedTask,
            (_, _, _) => ValueTask.CompletedTask,
            _ => { });
        await using MqttZeroSessionEgress actor = new(
            session,
            connection,
            scheduler,
            services,
            _ => { });

        actor.Signal();
        await WaitUntilAsync(
            () => diagnostics.GetSnapshot().EgressDrainCount == 1,
            TestContext.Current.CancellationToken);
        actor.Signal();
        await WaitUntilAsync(
            () => diagnostics.GetSnapshot()
                .EgressEmptyDataDrainCount == 1,
            TestContext.Current.CancellationToken);

        Assert.Equal(
            2,
            diagnostics.GetSnapshot().EgressDrainCount);
        await actor.StopAsync();
    }

    [Fact(Timeout = 5_000)]
    public async Task SignalYieldsBeforeFirstDataDrain()
    {
        await using MqttZeroEventLoop shard = new(0, 32);
        await using MqttZeroEgressScheduler scheduler = new(
            shard,
            diagnostics: null);
        TaskCompletionSource blockerStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseBlocker = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource drainStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        int drainCount = 0;
        List<string> order = [];
        await using MqttZeroSessionEgress actor = CreateActor(
            scheduler,
            (_, _) => ValueTask.CompletedTask,
            _ =>
            {
                order.Add("drain");
                Interlocked.Increment(ref drainCount);
                drainStarted.TrySetResult();
                return ValueTask.FromResult(false);
            },
            _ => { });

        await shard.EnqueueAsync(
            new DelegateShardWork(
                async cancellationToken =>
                {
                    blockerStarted.TrySetResult();
                    await releaseBlocker.Task.WaitAsync(cancellationToken);
                }),
            TestContext.Current.CancellationToken);
        await blockerStarted.Task.WaitAsync(
            TestContext.Current.CancellationToken);
        actor.Signal();
        await Task.Delay(
            TimeSpan.FromMilliseconds(20),
            TestContext.Current.CancellationToken);
        await shard.EnqueueAsync(
            new DelegateShardWork(
                _ =>
                {
                    order.Add("batch");
                    return ValueTask.CompletedTask;
                }),
            TestContext.Current.CancellationToken);
        releaseBlocker.TrySetResult();
        await drainStarted.Task.WaitAsync(
            TestContext.Current.CancellationToken);

        await WaitUntilAsync(
            () => Volatile.Read(ref drainCount) == 1,
            TestContext.Current.CancellationToken);
        Assert.Equal(["batch", "drain"], order);
        await actor.StopAsync();
    }

    [Fact(Timeout = 5_000)]
    public async Task MultipleSignalsCoalesceIntoOneActiveDrain()
    {
        await using MqttZeroEventLoop shard = new(0, 32);
        await using MqttZeroEgressScheduler scheduler = new(
            shard,
            diagnostics: null);
        TaskCompletionSource firstDrainStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseFirstDrain = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        int drainCount = 0;
        await using MqttZeroSessionEgress actor = CreateActor(
            scheduler,
            (_, _) => ValueTask.CompletedTask,
            async cancellationToken =>
            {
                int current = Interlocked.Increment(ref drainCount);
                if (current == 1)
                {
                    firstDrainStarted.TrySetResult();
                    await releaseFirstDrain.Task.WaitAsync(cancellationToken);
                }

                return false;
            },
            _ => { });

        actor.Signal();
        actor.Signal();
        actor.Signal();
        await firstDrainStarted.Task.WaitAsync(
            TestContext.Current.CancellationToken);
        Assert.Equal(1, Volatile.Read(ref drainCount));
        actor.Signal();

        releaseFirstDrain.TrySetResult();
        await WaitUntilAsync(
            () => Volatile.Read(ref drainCount) == 2,
            TestContext.Current.CancellationToken);
        await actor.StopAsync();
    }

    [Fact(Timeout = 5_000)]
    public async Task ControlFramesAreWrittenBeforeDataDrain()
    {
        await using MqttZeroEventLoop shard = new(0, 32);
        await using MqttZeroEgressScheduler scheduler = new(
            shard,
            diagnostics: null);
        List<string> sequence = [];
        using MqttZeroMemoryPool bufferPool = new(MqttZeroMemoryPoolLayout.Default);
        using MqttZeroEgressControlFramePool framePool =
            new(bufferPool);
        TaskCompletionSource<FlushResult> flushCompletion = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource flushStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        int drainCount = 0;
        MqttZeroSessionEgress? actorReference = null;
        await using MqttZeroSessionEgress actor = CreateActor(
            scheduler,
            (frames, _) =>
            {
                sequence.Add("control");
                return ValueTask.CompletedTask;
            },
            _ =>
            {
                int current = Interlocked.Increment(ref drainCount);
                if (current == 1)
                {
                    Assert.False(actorReference!.BeginFlush(
                        new ValueTask<FlushResult>(flushCompletion.Task)));
                    flushStarted.TrySetResult();
                }
                else
                {
                    sequence.Add("data");
                }

                return ValueTask.FromResult(false);
            },
            _ => { });
        actorReference = actor;
        MqttZeroEgressControlFrame control = CreateFrame(framePool);

        actor.Signal();
        await flushStarted.Task.WaitAsync(
            TestContext.Current.CancellationToken);
        Task controlCompletion = actor.PostControlAsync(
            control,
            TestContext.Current.CancellationToken).AsTask();
        actor.Signal();
        try
        {
            await Task.Delay(
                TimeSpan.FromMilliseconds(20),
                TestContext.Current.CancellationToken);
            Assert.Empty(sequence);
            flushCompletion.TrySetResult(new FlushResult(false, false));
            await controlCompletion.WaitAsync(
                TestContext.Current.CancellationToken);
            await WaitUntilAsync(
                () => sequence.Count == 2,
                TestContext.Current.CancellationToken);
            Assert.Equal(["control", "data"], sequence);
        }
        finally
        {
            control.Release();
            await actor.StopAsync();
        }
    }

    [Fact(Timeout = 5_000)]
    public async Task StopWaitsForInFlightControlAndRejectsNewSignals()
    {
        await using MqttZeroEventLoop shard = new(0, 32);
        await using MqttZeroEgressScheduler scheduler = new(
            shard,
            diagnostics: null);
        TaskCompletionSource controlWriteStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseControlWrite = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        using MqttZeroMemoryPool bufferPool = new(MqttZeroMemoryPoolLayout.Default);
        using MqttZeroEgressControlFramePool framePool =
            new(bufferPool);
        await using MqttZeroSessionEgress actor = CreateActor(
            scheduler,
            async (_, cancellationToken) =>
            {
                controlWriteStarted.TrySetResult();
                await releaseControlWrite.Task.WaitAsync(cancellationToken);
            },
            _ => ValueTask.FromResult(false),
            _ => { });
        MqttZeroEgressControlFrame control = CreateFrame(framePool);
        Task completion = actor.PostControlAsync(
            control,
            TestContext.Current.CancellationToken).AsTask();
        await controlWriteStarted.Task.WaitAsync(
            TestContext.Current.CancellationToken);

        Task stop = actor.StopAsync().AsTask();
        releaseControlWrite.TrySetResult();
        await stop.WaitAsync(TestContext.Current.CancellationToken);

        try
        {
            await completion.WaitAsync(
                TimeSpan.FromSeconds(1),
                TestContext.Current.CancellationToken);
        }
        finally
        {
            control.Release();
        }

        MqttZeroEgressControlFrame rejected = CreateFrame(framePool);
        try
        {
            await Assert.ThrowsAnyAsync<Exception>(async () =>
                await actor.PostControlAsync(
                    rejected,
                    TestContext.Current.CancellationToken));
        }
        finally
        {
            rejected.Release();
        }
    }

    [Fact(Timeout = 10_000)]
    public async Task OffShardControlPostReturnsBeforeTheFrameIsWritten()
    {
        CancellationToken cancellationToken =
            TestContext.Current.CancellationToken;
        await using MqttZeroEventLoop shard = new(0, 32);
        await using MqttZeroEgressScheduler scheduler = new(
            shard,
            diagnostics: null);
        TaskCompletionSource controlWriteStarted = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseControlWrite = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        using MqttZeroMemoryPool bufferPool = new(MqttZeroMemoryPoolLayout.Default);
        using MqttZeroEgressControlFramePool framePool =
            new(bufferPool);
        await using MqttZeroSessionEgress actor = CreateActor(
            scheduler,
            async (_, token) =>
            {
                controlWriteStarted.TrySetResult();
                await releaseControlWrite.Task.WaitAsync(token);
            },
            _ => ValueTask.FromResult(false),
            _ => { });
        MqttZeroEgressControlFrame frame = CreateFrame(framePool);
        try
        {
            Task<bool> post = Task.Run(
                async () => await actor.PostControlAsync(
                    frame,
                    cancellationToken,
                    waitForWrite: false),
                cancellationToken);

            Assert.True(
                await post.WaitAsync(
                    TimeSpan.FromSeconds(5),
                    cancellationToken));
            await controlWriteStarted.Task.WaitAsync(
                TimeSpan.FromSeconds(5),
                cancellationToken);
            ValueTask frameCompletion = frame.WaitAsync();
            Assert.False(frameCompletion.IsCompleted);

            releaseControlWrite.TrySetResult();
            await frameCompletion.AsTask().WaitAsync(
                TimeSpan.FromSeconds(5),
                cancellationToken);
        }
        finally
        {
            releaseControlWrite.TrySetResult();
            frame.Release();
            await actor.StopAsync();
        }
    }

    private static MqttZeroSessionEgress CreateActor(
        MqttZeroEgressScheduler scheduler,
        Func<
            IReadOnlyList<MqttZeroEgressControlFrame>,
            CancellationToken,
            ValueTask> writeControls,
        Func<CancellationToken, ValueTask<bool>> drainData,
        Action<Exception> faulted)
    {
        return new MqttZeroSessionEgress(
            scheduler,
            writeControls,
            drainData,
            faulted);
    }

    private static MqttZeroEgressControlFrame CreateFrame(
        MqttZeroEgressControlFramePool framePool)
    {
        MqttZeroEgressControlFrame frame = framePool.Rent(1);
        Span<byte> span = frame.Writer.GetSpan(1);
        span[0] = 0;
        frame.Writer.Advance(1);
        return frame;
    }

    private static async Task WaitUntilAsync(
        Func<bool> predicate,
        CancellationToken cancellationToken)
    {
        using CancellationTokenSource timeout =
            CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(2));
        while (!predicate())
        {
            await Task.Delay(
                TimeSpan.FromMilliseconds(10),
                timeout.Token);
        }
    }

    private sealed class DelegateShardWork : MqttZeroShardWork
    {
        private readonly Func<CancellationToken, ValueTask> _execute;

        public DelegateShardWork(
            Func<CancellationToken, ValueTask> execute)
        {
            _execute = execute;
        }

        public override ValueTask ExecuteAsync(
            MqttZeroEventLoop shard,
            CancellationToken cancellationToken)
        {
            return _execute(cancellationToken);
        }
    }
}
