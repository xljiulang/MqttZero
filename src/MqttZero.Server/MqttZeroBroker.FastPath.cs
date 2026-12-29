using MqttZero.Server.Interceptors;
using MqttZero.Server.Clients;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Routing;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using System.Buffers;

using MqttZero.Server.Memory;

namespace MqttZero.Server;

/// <summary>
/// MQTT 5 Broker 主体，按连接、会话、路由、投递与生命周期拆成多个分部文件。
/// </summary>
internal sealed partial class MqttZeroBroker
{
    /// <summary>
    /// 路由发布租约Fast。
    /// </summary>
    /// <param name="sender">sender。</param>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="suppressPublisherAck">suppressPublisher确认。</param>
    /// <param name="scheduleQosZeroWithoutWaiting">scheduleQosZeroWithoutWaiting。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    /// <remarks>
    /// 租约由调用方持有，本方法只在内部临时借用；返回前必须完成投递与发布者确认。
    /// </remarks>
    private async ValueTask RoutePublishLeaseFastAsync(
        MqttZeroSessionState sender,
        MqttZeroBrokerClientConnection senderConnection,
        MqttZeroMessageLease lease,
        bool suppressPublisherAck,
        bool scheduleQosZeroWithoutWaiting = false,
        CancellationToken cancellationToken = default)
    {
        MqttZeroPreparedPublish prepared =
            await PreparePublishForDispatchAsync(
                sender,
                senderConnection,
                lease,
                ensureOwned: false,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        if (prepared.Result != MqttZeroInterceptionResult.Continue ||
            prepared.Lease == null)
        {
            await RejectPreparedPublishAsync(
                senderConnection,
                lease,
                prepared,
                suppressPublisherAck,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        MqttZeroMessageLease effectiveLease = prepared.Lease;
        bool ownsEffectiveLease = !prepared.UsesSourceLease;

        try
        {
            effectiveLease.EnsureOwned();
            if (_fanoutDiagnostics.Enabled &&
                effectiveLease.DiagnosticOrdinal == 0)
            {
                effectiveLease.SetDiagnosticOrdinal(
                    GetNextOrderingOrdinal());
            }

            if (effectiveLease.RetainFlag)
            {
                await StoreRetainedMessageInMemoryAsync(
                    effectiveLease,
                    cancellationToken).ConfigureAwait(false);
            }

            MqttZeroFanoutDispatcher dispatcher =
                Volatile.Read(ref _fanoutDispatcher) ??
                throw new InvalidOperationException(
                    "The MQTTZero fanout dispatcher is not running.");
            MqttZeroShardSet shards = Volatile.Read(ref _shardSet) ??
                throw new InvalidOperationException(
                    "The MQTTZero event loop shards are not running.");
            int publisherShardId = sender.ShardId;
            if (effectiveLease.QualityOfServiceLevel ==
                MqttQualityOfServiceLevel.AtMostOnce)
            {
                MqttZeroRoutePlanBufferPool planBuffers =
                    Volatile.Read(ref _fanoutPlanBuffers) ??
                    throw new InvalidOperationException(
                        "The MQTTZero fanout planner buffers are not running.");
                MqttZeroRoutePlanBuffer buffer =
                    planBuffers.Rent();
                MqttZeroRoutePlan plan;
                try
                {
                    plan = MqttZeroRoutePlanner.Plan(
                        _routeEpochs.Current,
                        effectiveLease.Topic.Span,
                        sender,
                        shards.Count,
                        buffer);
                }
                catch
                {
                    planBuffers.Return(buffer);
                    throw;
                }

                if (plan.TotalDeliveryCount == 0)
                {
                    planBuffers.Return(buffer);
                }
                else
                {
                    if (scheduleQosZeroWithoutWaiting &&
                        plan.Batches[publisherShardId].Count > 0)
                    {
                        await dispatcher.DispatchScheduledAsync(
                            plan,
                            buffer,
                            effectiveLease,
                            senderConnection,
                            publisherShardId,
                            planBuffers.ReturnCallback,
                            cancellationToken)
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        await dispatcher.DispatchQosZeroAsync(
                            plan,
                            buffer,
                            effectiveLease,
                            senderConnection,
                            publisherShardId,
                            planBuffers.ReturnCallback,
                            cancellationToken).ConfigureAwait(false);
                    }
                }
            }
            else
            {
                // QoS 1/2 也只调度、不等待：等待其它分片完成会让本分片空转，
                // 并发发布时形成跨分片死锁。
                _ = await ScheduleFanoutAsync(
                    shards,
                    dispatcher,
                    sender,
                    senderConnection,
                    effectiveLease,
                    publisherShardId,
                    cancellationToken).ConfigureAwait(false);
            }

            if (!suppressPublisherAck &&
                effectiveLease.QualityOfServiceLevel ==
                MqttQualityOfServiceLevel.AtLeastOnce)
            {
                await senderConnection.SendPubAckAsync(
                    effectiveLease.PacketIdentifier,
                    MqttReasonCode.Success,
                    cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (ownsEffectiveLease)
            {
                effectiveLease.Release();
            }
        }
    }

}
