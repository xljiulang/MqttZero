using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Clients;
using MqttZero.Server.Retained;
using MqttZero.Server.Routing;
using MqttZero.Server.Sessions;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;

namespace MqttZero.Server;

/// <summary>
/// MQTT 5 Broker 主体，按连接、会话、路由、投递与生命周期拆成多个分部文件。
/// </summary>
internal sealed partial class MqttZeroBroker
{
    /// <summary>
    /// 处理报文。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask ProcessPacketAsync(
        MqttZeroSessionState session,
        MqttZeroBrokerClientConnection connection,
        MqttPacket packet,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(ProcessPacketAsync));
        switch (packet)
        {
            case MqttSubscribePacket subscribePacket:
                await ProcessSubscribeAsync(session, connection, subscribePacket, cancellationToken)
                    .ConfigureAwait(false);
                break;
            case MqttUnsubscribePacket unsubscribePacket:
                await ProcessUnsubscribeAsync(session, connection, unsubscribePacket, cancellationToken)
                    .ConfigureAwait(false);
                break;
            case MqttPublishPacket publishPacket:
                ResolveTopicAlias(connection, publishPacket);
                await RoutePublishAsync(
                    session,
                    publishPacket,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                break;
            case MqttPingReqPacket:
                await connection.SendPingRespAsync(cancellationToken).ConfigureAwait(false);
                break;
            case MqttPubAckPacket pubAckPacket:
                await ProcessOutboundPubAckAsync(
                    session,
                    connection,
                    pubAckPacket.PacketIdentifier,
                    cancellationToken).ConfigureAwait(false);
                break;
            case MqttPubRecPacket pubRecPacket:
                await ProcessOutboundPubRecAsync(
                    session,
                    connection,
                    pubRecPacket.PacketIdentifier,
                    pubRecPacket.ReasonCode,
                    cancellationToken).ConfigureAwait(false);
                break;
            case MqttPubRelPacket pubRelPacket:
                await ProcessInboundPubRelAsync(
                    session,
                    connection,
                    pubRelPacket.PacketIdentifier,
                    cancellationToken).ConfigureAwait(false);
                break;
            case MqttPubCompPacket pubCompPacket:
                await ProcessOutboundPubCompAsync(
                    session,
                    connection,
                    pubCompPacket.PacketIdentifier,
                    cancellationToken).ConfigureAwait(false);
                break;
            case MqttDisconnectPacket disconnectPacket:
                if (disconnectPacket.ServerReference != null)
                {
                    await connection.CloseAsync(
                        MqttReasonCode.ProtocolError,
                        cancellationToken).ConfigureAwait(false);
                    break;
                }

                if (disconnectPacket.SessionExpiryInterval.HasValue)
                {
                    session.ExpiryInterval = ClampSessionExpiry(
                        disconnectPacket.SessionExpiryInterval.Value);
                }

                break;
            default:
                await connection.CloseAsync(
                    MqttReasonCode.ProtocolError,
                    cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    /// <summary>
    /// 处理出站Pub确认。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask ProcessOutboundPubAckAsync(
        MqttZeroSessionState session,
        MqttZeroBrokerClientConnection connection,
        ushort packetIdentifier,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(ProcessOutboundPubAckAsync));
        MqttZeroQueuedMessage? acknowledgedMessage = null;
        bool protocolViolation = false;
        if (session.InflightMessages.TryGetValue(
                packetIdentifier,
                out acknowledgedMessage))
        {
            if (acknowledgedMessage.QualityOfServiceLevel ==
                MqttQualityOfServiceLevel.AtLeastOnce)
            {
                session.InflightMessages.Remove(packetIdentifier);
            }
            else
            {
                acknowledgedMessage = null;
                protocolViolation = true;
            }
        }

        if (protocolViolation)
        {
            await connection.CloseAsync(
                MqttReasonCode.ProtocolError,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        if (acknowledgedMessage != null)
        {
            if (_messageStore.IsEnabled)
            {
                try
                {
                    await DeleteMessageAsync(
                        session.ClientId,
                        acknowledgedMessage.MessageId,
                        cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    session.InflightMessages[packetIdentifier] =
                        acknowledgedMessage;

                    throw;
                }
            }

            acknowledgedMessage.Release();
        }

        SignalEgress(session);
    }

    /// <summary>
    /// 处理订阅。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask ProcessSubscribeAsync(
        MqttZeroSessionState session,
        MqttZeroBrokerClientConnection connection,
        MqttSubscribePacket packet,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(ProcessSubscribeAsync));
        byte[] reasonCodes = new byte[packet.Subscriptions.Count];
        string?[] reasonStrings = new string?[packet.Subscriptions.Count];
        bool[] existed = new bool[packet.Subscriptions.Count];
        bool[] subscribed = new bool[packet.Subscriptions.Count];
        bool changed = false;
        List<MqttZeroSubscription> original =
            [.. session.Subscriptions.Snapshot()];

        List<MqttZeroSubscription> candidate = new(original);
        for (int index = 0; index < packet.Subscriptions.Count; index++)
        {
            MqttSubscriptionRequest request = packet.Subscriptions[index];
            MqttZeroSubscriptionDecision decision =
                await EvaluateSubscriptionAsync(
                    connection,
                    request,
                    packet.SubscriptionIdentifier,
                    candidate,
                    cancellationToken).ConfigureAwait(false);
            if (decision.CloseConnection)
            {
                await connection.CloseAsync(decision.ReasonCode, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            reasonCodes[index] = (byte)decision.ReasonCode;
            reasonStrings[index] = decision.ReasonString;
            existed[index] = decision.Existed;
            subscribed[index] =
                decision.Outcome == MqttZeroOperationOutcome.Accepted;
            changed |= decision.Outcome == MqttZeroOperationOutcome.Accepted;
        }

        MqttSubAckPacket subAck = new()
        {
            PacketIdentifier = packet.PacketIdentifier,
            ReasonCodes = reasonCodes,
            ReasonString = ResolveSubAckReasonString(
                reasonCodes,
                reasonStrings)
        };
        connection.EnsureSubAckCanBeSent(subAck);
        if (changed)
        {
            await CommitSubscriptionsAsync(
                session,
                original,
                candidate,
                cancellationToken).ConfigureAwait(false);
        }

        await connection.SendSubAckAsync(
            subAck,
            cancellationToken).ConfigureAwait(false);

        for (int index = 0; index < packet.Subscriptions.Count; index++)
        {
            MqttSubscriptionRequest request = packet.Subscriptions[index];
            if (!subscribed[index] ||
                !ShouldDeliverRetained(request, existed[index]))
            {
                continue;
            }

            await DeliverRetainedForSubscriptionAsync(
                session,
                request,
                packet.SubscriptionIdentifier,
                cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 处理退订。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask ProcessUnsubscribeAsync(
        MqttZeroSessionState session,
        MqttZeroBrokerClientConnection connection,
        MqttUnsubscribePacket packet,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(ProcessUnsubscribeAsync));
        byte[] reasonCodes = new byte[packet.TopicFilters.Count];
        bool changed = false;
        List<MqttZeroSubscription> original =
            [.. session.Subscriptions.Snapshot()];

        List<MqttZeroSubscription> candidate = new(original);
        for (int index = 0; index < packet.TopicFilters.Count; index++)
        {
            MqttZeroUnsubscriptionDecision decision =
                await EvaluateUnsubscriptionAsync(
                    connection,
                    packet.TopicFilters[index],
                    candidate,
                    cancellationToken).ConfigureAwait(false);
            if (decision.CloseConnection)
            {
                await connection.CloseAsync(decision.ReasonCode, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            reasonCodes[index] = (byte)decision.ReasonCode;
            changed |= decision.Changed;
        }

        MqttUnsubAckPacket unsubAck = new()
        {
            PacketIdentifier = packet.PacketIdentifier,
            ReasonCodes = reasonCodes
        };
        connection.EnsureUnsubAckCanBeSent(unsubAck);
        if (changed)
        {
            await CommitSubscriptionsAsync(
                session,
                original,
                candidate,
                cancellationToken).ConfigureAwait(false);
        }

        await connection.SendUnsubAckAsync(
            unsubAck,
            cancellationToken).ConfigureAwait(false);
    }

}
