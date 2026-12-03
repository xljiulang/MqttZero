using MqttZero.Server.Clients;
using MqttZero.Server.Egress;
using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Publishing;
using MqttZero.Server.Retained;
using MqttZero.Server.Routing;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using System.Buffers;
using System.Text;

using MqttZero.Server.Memory;

namespace MqttZero.Server.Broker;

/// <summary>
/// MQTT 5 Broker 主体，按连接、会话、路由、投递与生命周期拆成多个分部文件。
/// </summary>
public sealed partial class MqttZeroBroker
{
    /// <summary>尝试按客户端标识获取已连接客户端句柄。</summary>
    public bool TryGetClient(
        string clientId,
        out MqttZeroConnectedClient? client)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        if (!_sessions.TryGetValue(clientId, out MqttZeroSessionState? session))
        {
            client = null;
            return false;
        }

        MqttZeroClientConnection? connection = session.Connection;

        if (connection == null || connection.IsClosed)
        {
            client = null;
            return false;
        }

        client = connection.ConnectedClient;
        return true;
    }

    /// <summary>
    /// 判断是否连接Attached。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    internal static bool IsConnectionAttached(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection)
    {
        return ReferenceEquals(session.Connection, connection);
    }

    /// <summary>
    /// 创建客户端快照。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <returns>对应的结果。</returns>
    internal static MqttZeroClientSnapshot CreateClientSnapshot(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection)
    {
        EnsureAttached(session, connection);

        return new MqttZeroClientSnapshot
        {
            ClientId = session.ClientId,
            UserName = connection.ClientInfo.UserName,
            RemoteEndPoint = connection.RemoteEndPoint,
            IsSecure = connection.IsSecure,
            IsWebSocket = connection.IsWebSocket,
            ProtocolVersion = connection.ClientInfo.ProtocolVersion,
            SubscriptionCount = session.Subscriptions.Count,
            Statistics = connection.GetStatistics()
        };
    }

    /// <summary>
    /// 订阅Connected客户端。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="subscriptions">订阅。</param>
    /// <param name="subscriptionIdentifier">订阅标识符。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    internal ValueTask<IReadOnlyList<MqttZeroSubscribeResult>> SubscribeConnectedClientAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        IReadOnlyList<MqttSubscriptionRequest> subscriptions,
        uint? subscriptionIdentifier,
        CancellationToken cancellationToken)
    {
        return InvokeOnSessionShardAsync(
            session,
            InvokeAsync,
            cancellationToken);

        ValueTask<IReadOnlyList<MqttZeroSubscribeResult>> InvokeAsync(
            CancellationToken token)
        {
            return SubscribeConnectedClientCoreAsync(
                session,
                connection,
                subscriptions,
                subscriptionIdentifier,
                token);
        }
    }

    /// <summary>
    /// 订阅Connected客户端。
    /// </summary>
    private async ValueTask<IReadOnlyList<MqttZeroSubscribeResult>>
        SubscribeConnectedClientCoreAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        IReadOnlyList<MqttSubscriptionRequest> subscriptions,
        uint? subscriptionIdentifier,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(SubscribeConnectedClientCoreAsync));
        EnsureAttached(session, connection);
        ArgumentNullException.ThrowIfNull(subscriptions);
        List<MqttZeroSubscribeResult> results = new(subscriptions.Count);
        bool changed = false;
        List<MqttZeroSubscription> original =
            [.. session.Subscriptions.Snapshot()];

        List<MqttZeroSubscription> candidate = new(original);
        List<MqttSubscriptionRequest> retainedRequests = [];
        for (int index = 0; index < subscriptions.Count; index++)
        {
            MqttSubscriptionRequest request = subscriptions[index];
            if (!MqttZeroProtocolValidator.IsValidTopicFilter(request.TopicFilter))
            {
                results.Add(new MqttZeroSubscribeResult
                {
                    TopicFilter = Encoding.UTF8.GetString(request.TopicFilter.FirstSpan),
                    QualityOfServiceLevel = request.QualityOfServiceLevel,
                    ReasonCode = MqttReasonCode.TopicFilterInvalid
                });
                continue;
            }

            MqttZeroSubscriptionDecision decision =
                await EvaluateSubscriptionAsync(
                    connection,
                    request,
                    subscriptionIdentifier,
                    candidate,
                    cancellationToken).ConfigureAwait(false);
            if (decision.CloseConnection)
            {
                await connection.CloseAsync(decision.ReasonCode, cancellationToken)
                    .ConfigureAwait(false);
                throw new InvalidOperationException("The subscription closed the connection.");
            }

            bool quotaExceeded =
                decision.Outcome == MqttZeroSubscriptionOutcome.QuotaExceeded;
            results.Add(new MqttZeroSubscribeResult
            {
                TopicFilter = GetTopicFilterText(request.TopicFilter),
                QualityOfServiceLevel = quotaExceeded
                    ? default
                    : request.QualityOfServiceLevel,
                ReasonCode = decision.ReasonCode
            });
            if (decision.Outcome != MqttZeroSubscriptionOutcome.Subscribed)
            {
                continue;
            }

            changed = true;
            if (!ShouldDeliverRetained(request, decision.Existed))
            {
                continue;
            }

            retainedRequests.Add(request);
        }

        if (changed)
        {
            await CommitSubscriptionsAsync(
                session,
                original,
                candidate,
                cancellationToken).ConfigureAwait(false);
        }

        for (int index = 0; index < retainedRequests.Count; index++)
        {
            await DeliverRetainedForSubscriptionAsync(
                session,
                retainedRequests[index],
                subscriptionIdentifier,
                cancellationToken).ConfigureAwait(false);
        }

        return results;
    }

    /// <summary>
    /// 退订Connected客户端。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="topicFilters">主题过滤器。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    internal ValueTask<IReadOnlyList<MqttZeroUnsubscribeResult>> UnsubscribeConnectedClientAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        IReadOnlyList<string> topicFilters,
        CancellationToken cancellationToken)
    {
        return InvokeOnSessionShardAsync(
            session,
            InvokeAsync,
            cancellationToken);

        ValueTask<IReadOnlyList<MqttZeroUnsubscribeResult>> InvokeAsync(
            CancellationToken token)
        {
            return UnsubscribeConnectedClientCoreAsync(
                session,
                connection,
                topicFilters,
                token);
        }
    }

    /// <summary>
    /// 退订Connected客户端。
    /// </summary>
    private async ValueTask<IReadOnlyList<MqttZeroUnsubscribeResult>>
        UnsubscribeConnectedClientCoreAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        IReadOnlyList<string> topicFilters,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(UnsubscribeConnectedClientCoreAsync));
        EnsureAttached(session, connection);
        ArgumentNullException.ThrowIfNull(topicFilters);
        List<MqttZeroUnsubscribeResult> results = new(topicFilters.Count);
        bool changed = false;
        List<MqttZeroSubscription> original =
            [.. session.Subscriptions.Snapshot()];

        List<MqttZeroSubscription> candidate = new(original);
        foreach (string topicFilter in topicFilters)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(topicFilter);
            ReadOnlySequence<byte> encodedFilter =
                new(Encoding.UTF8.GetBytes(topicFilter));
            if (!MqttZeroProtocolValidator.IsValidTopicFilter(encodedFilter))
            {
                results.Add(new MqttZeroUnsubscribeResult
                {
                    TopicFilter = topicFilter,
                    ReasonCode = MqttReasonCode.TopicFilterInvalid
                });
                continue;
            }

            MqttZeroUnsubscriptionDecision decision =
                await EvaluateUnsubscriptionAsync(
                    connection,
                    encodedFilter,
                    candidate,
                    cancellationToken).ConfigureAwait(false);
            if (decision.CloseConnection)
            {
                await connection.CloseAsync(decision.ReasonCode, cancellationToken)
                    .ConfigureAwait(false);
                throw new InvalidOperationException("The unsubscribe closed the connection.");
            }

            changed |= decision.Changed;
            results.Add(new MqttZeroUnsubscribeResult
            {
                TopicFilter = topicFilter,
                ReasonCode = decision.ReasonCode
            });
        }

        if (changed)
        {
            await CommitSubscriptionsAsync(
                session,
                original,
                candidate,
                cancellationToken).ConfigureAwait(false);
        }

        return results;
    }

    /// <summary>
    /// 发送发布To客户端。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="message">消息。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    internal ValueTask<bool> TrySendPublishToClientAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken)
    {
        return InvokeOnSessionShardAsync(
            session,
            InvokeAsync,
            cancellationToken);

        ValueTask<bool> InvokeAsync(CancellationToken token)
        {
            return SendPublishToClientCoreAsync(
                session,
                connection,
                message,
                token);
        }
    }

    /// <summary>
    /// 发送发布To客户端。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="message">消息。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<bool> SendPublishToClientCoreAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(SendPublishToClientCoreAsync));
        ArgumentNullException.ThrowIfNull(message);
        ArgumentException.ThrowIfNullOrWhiteSpace(message.Topic);
        if (!IsConnectionAttached(session, connection) ||
            State != MqttZeroBrokerState.Running)
        {
            return false;
        }

        ReadOnlySequence<byte> topic = new(Encoding.UTF8.GetBytes(message.Topic));
        if (!MqttZeroProtocolValidator.IsValidTopicName(topic))
        {
            throw new ArgumentException("The MQTT topic name is invalid.", nameof(message));
        }

        MqttPublishProperties properties = message.Properties ?? MqttPublishProperties.Empty;
        if (properties.PayloadFormatIndicator == MqttPayloadFormatIndicator.Utf8 &&
            !MqttZeroProtocolValidator.IsValidUtf8(message.Payload))
        {
            throw new ArgumentException("The MQTT payload is not valid UTF-8.", nameof(message));
        }

        ReadOnlySequence<byte> encodedProperties = MqttPublishPropertiesCodec.Encode(properties);
        MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
            topic,
            encodedProperties,
            message.Payload,
            message.QualityOfServiceLevel,
            message.Retain,
            properties.MessageExpiryInterval,
            null,
            _bufferPool);
        lease.SetExpiresAt(CalculateMessageExpiresAt(properties.MessageExpiryInterval));
        try
        {
            MqttZeroPublishView view = new(
                lease.TopicSequence,
                lease.PropertiesSequence,
                lease.PayloadSequence,
                lease.QualityOfServiceLevel,
                0,
                false,
                lease.RetainFlag,
                lease.MessageExpiryInterval,
                null,
                null);
            if (MqttPublishPacketCodec.GetEncodedLength(
                    view,
                    MqttProtocolVersion.V500) > _options.MaxPacketSize)
            {
                throw new InvalidOperationException(
                    "The outbound MQTT packet exceeds the broker maximum packet size.");
            }

            await EnqueueLeaseAsync(
                session,
                lease,
                message.QualityOfServiceLevel,
                message.Retain,
                ReadOnlyMemory<uint>.Empty,
                null,
                cancellationToken).ConfigureAwait(false);
            return true;
        }
        finally
        {
            lease.Release();
        }
    }

    /// <summary>
    /// 断开Connected客户端。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    internal ValueTask<bool> TryDisconnectConnectedClientAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        return InvokeOnSessionShardAsync(
            session,
            InvokeAsync,
            cancellationToken);

        ValueTask<bool> InvokeAsync(CancellationToken token)
        {
            return DisconnectConnectedClientCoreAsync(
                session,
                connection,
                reasonCode,
                token);
        }
    }

    /// <summary>
    /// 断开Connected客户端。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private static async ValueTask<bool> DisconnectConnectedClientCoreAsync(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        MqttZeroShardOwnership.EnsureCurrent(
            session.ShardId,
            nameof(DisconnectConnectedClientCoreAsync));
        if (!ReferenceEquals(session.Connection, connection))
        {
            return false;
        }

        MqttZeroSessionEgress? pump = session.TakeEgress();
        await StopEgressAsync(pump).ConfigureAwait(false);
        await connection.CloseAsync(reasonCode, cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// 调用On会话分片。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="operation">对应的 operation。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private ValueTask<T> InvokeOnSessionShardAsync<T>(
        MqttZeroSessionState session,
        Func<CancellationToken, ValueTask<T>> operation,
        CancellationToken cancellationToken)
    {
        MqttZeroShardSet? shards = Volatile.Read(ref _shardSet);
        if (shards == null)
        {
            return operation(cancellationToken);
        }

        if (session.ShardId < 0 || session.ShardId >= shards.Count)
        {
            throw new InvalidOperationException(
                "The MQTT session references an invalid event loop shard.");
        }

        return shards[session.ShardId].InvokeAsync(
            operation,
            cancellationToken);
    }

    /// <summary>
    /// 确保Attached。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    private static void EnsureAttached(
        MqttZeroSessionState session,
        MqttZeroClientConnection connection)
    {
        if (!ReferenceEquals(session.Connection, connection))
        {
            throw new InvalidOperationException(
                "The connected client handle is stale.");
        }
    }
}

