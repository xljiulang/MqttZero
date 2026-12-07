using MqttZero.Server.Interceptors;
using MqttZero.Server.Clients;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Routing;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using MqttZero.Server.Storage;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO.Pipelines;

using MqttZero.Server.Memory;

namespace MqttZero.Server;

/// <summary>
/// MQTT 5 Broker 主体，按连接、会话、路由、投递与生命周期拆成多个分部文件。
/// </summary>
internal sealed partial class MqttZeroBroker
{
    /// <summary>
    /// 受理入站Qos2。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="connection">连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="packetIdentifier">报文标识符。</param>
    /// <param name="releaseSourceLease">release来源租约。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<bool> AcceptInboundQos2Async(
        MqttZeroSessionState session,
        MqttZeroBrokerClientConnection connection,
        MqttZeroMessageLease lease,
        ushort packetIdentifier,
        bool releaseSourceLease,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            session,
            nameof(AcceptInboundQos2Async));
        bool diagnosticsEnabled = _fanoutDiagnostics.Enabled;
        long inboundStarted = diagnosticsEnabled
            ? Stopwatch.GetTimestamp()
            : 0;
        bool duplicate = false;
        bool receiveMaximumExceeded = false;
        if (session.InboundQos2Messages.ContainsKey(packetIdentifier))
        {
            duplicate = true;
        }
        else if (session.InboundQos2Messages.Count >=
            _options.MaxAwaitingPubRel)
        {
            receiveMaximumExceeded = true;
        }

        if (duplicate)
        {
            await connection.SendPubRecAsync(
                packetIdentifier,
                MqttReasonCode.Success,
                cancellationToken).ConfigureAwait(false);
            return false;
        }

        if (receiveMaximumExceeded)
        {
            await connection.SendPubRecAsync(
                packetIdentifier,
                MqttReasonCode.ReceiveMaximumExceeded,
                cancellationToken).ConfigureAwait(false);
            await connection.CloseAsync(
                MqttReasonCode.ReceiveMaximumExceeded,
                cancellationToken).ConfigureAwait(false);
            return false;
        }

        MqttZeroPreparedPublish prepared = await PreparePublishForDispatchAsync(
            session,
            connection,
            lease,
            cancellationToken).ConfigureAwait(false);
        if (prepared.Result == MqttZeroInterceptionResult.CloseConnection)
        {
            await connection.CloseAsync(
                prepared.ReasonCode == MqttReasonCode.Success
                    ? MqttReasonCode.NotAuthorized
                    : prepared.ReasonCode,
                prepared.ReasonString,
                cancellationToken).ConfigureAwait(false);
            return false;
        }

        if (prepared.Result != MqttZeroInterceptionResult.Continue ||
            prepared.Lease == null)
        {
            await connection.SendPubRecWithReasonAsync(
                packetIdentifier,
                prepared.ReasonCode,
                prepared.ReasonString,
                cancellationToken).ConfigureAwait(false);
            return false;
        }

        MqttZeroMessageLease storedLease = prepared.Lease;
        bool inserted =
            session.InboundQos2Messages.Count < _options.MaxAwaitingPubRel &&
            session.InboundQos2Messages.TryAdd(packetIdentifier, storedLease);
        if (inserted)
        {
            session.RoutedInboundQos2Messages.Remove(packetIdentifier);
        }

        if (!inserted)
        {
            if (releaseSourceLease &&
                !prepared.UsesSourceLease)
            {
                storedLease.Release();
            }

            await connection.SendPubRecAsync(
                packetIdentifier,
                MqttReasonCode.Success,
                cancellationToken).ConfigureAwait(false);
            return false;
        }

        if (_messageStore.IsEnabled)
        {
            try
            {
                await SaveInboundQos2Async(
                    storedLease,
                    session.ClientId,
                    packetIdentifier,
                    cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                if (session.InboundQos2Messages.TryGetValue(
                        packetIdentifier,
                        out MqttZeroMessageLease? stored) &&
                    ReferenceEquals(stored, storedLease))
                {
                    session.InboundQos2Messages.Remove(packetIdentifier);
                }

                if (releaseSourceLease &&
                    !prepared.UsesSourceLease)
                {
                    storedLease.Release();
                }

                throw;
            }
        }

        // 非持久化快路径在首次收到 PUBLISH 时就投递：去重仍按 packet id 保持
        // exactly-once，PUBREL 只清理状态并回 PUBCOMP。带 retain 的消息继续等
        // PUBREL，避免把保留消息的存储写进 PUBREC 的等待路径。
        if (CanDispatchInboundQos2 && !storedLease.RetainFlag)
        {
            try
            {
                await RoutePreparedLeaseAsync(
                    session,
                    connection,
                    storedLease,
                    cancellationToken).ConfigureAwait(false);
                session.RoutedInboundQos2Messages[packetIdentifier] =
                    MqttReasonCode.Success;
            }
            catch
            {
                if (session.InboundQos2Messages.TryGetValue(
                        packetIdentifier,
                        out MqttZeroMessageLease? stored) &&
                    ReferenceEquals(stored, storedLease))
                {
                    session.InboundQos2Messages.Remove(packetIdentifier);
                    session.RoutedInboundQos2Messages.Remove(packetIdentifier);
                }

                if (releaseSourceLease &&
                    !prepared.UsesSourceLease)
                {
                    storedLease.Release();
                }

                throw;
            }
        }

        if (releaseSourceLease &&
            !prepared.UsesSourceLease)
        {
            lease.Release();
        }

        await connection.SendPubRecAsync(
            packetIdentifier,
            MqttReasonCode.Success,
            cancellationToken).ConfigureAwait(false);
        if (diagnosticsEnabled)
        {
            _fanoutDiagnostics.RecordQos2InboundPublish(
                Stopwatch.GetTimestamp() - inboundStarted);
        }

        return true;
    }

    /// <summary>
    /// 路由发布。
    /// </summary>
    /// <param name="sender">对应的 sender。</param>
    /// <param name="packet">报文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <param name="publisherShardId">publisher分片Id。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask RoutePublishAsync(
        MqttZeroSessionState? sender,
        MqttPublishPacket packet,
        CancellationToken cancellationToken,
        int publisherShardId = 0)
    {
        if (sender != null)
        {
            EnsureSessionShard(
                sender,
                nameof(RoutePublishAsync));
        }

        if (sender != null && packet.SubscriptionIdentifiers.Count > 0)
        {
            MqttZeroBrokerClientConnection? invalidConnection =
                sender.Connection;

            if (invalidConnection != null)
            {
                await invalidConnection.CloseAsync(
                    MqttReasonCode.ProtocolError,
                    cancellationToken).ConfigureAwait(false);
            }

            return;
        }

        MqttZeroPublishContext context = MqttZeroPublishContext.Rent();
        context.Topic = packet.TopicName;
        context.Payload = packet.Payload;
        context.Properties = packet.Properties;
        context.QualityOfServiceLevel = packet.QualityOfServiceLevel;
        context.Retain = packet.Retain;
        context.Sender = sender?.Connection?.ConnectedClient;
        await RoutePublishContextAsync(
            context,
            sender,
            packet.PacketIdentifier,
            publisherShardId,
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 路由一份发布上下文，方法结束时归还上下文。
    /// </summary>
    /// <param name="context">发布上下文。</param>
    /// <param name="sender">发送者会话；服务端发起时为 null。</param>
    /// <param name="packetIdentifier">发布者报文标识符；服务端发起时为 0。</param>
    /// <param name="publisherShardId">发布者分片。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask RoutePublishContextAsync(
        MqttZeroPublishContext context,
        MqttZeroSessionState? sender,
        ushort packetIdentifier,
        int publisherShardId,
        CancellationToken cancellationToken)
    {
        try
        {
            MqttZeroInterceptionResult interception =
                await RunPublishInterceptorsAsync(context, cancellationToken)
                    .ConfigureAwait(false);
            if (interception != MqttZeroInterceptionResult.Continue)
            {
                return;
            }

            int propertyLength = -1;
            if (sender == null)
            {
                propertyLength = MqttPublishPropertiesCodec.GetMessagePropertiesLength(
                    context.Properties,
                    Array.Empty<uint>(),
                    null);
                if (MqttPublishPacketCodec.GetEncodedLength(
                        (int)context.Topic.Length,
                        propertyLength,
                        (int)context.Payload.Length,
                        context.QualityOfServiceLevel,
                        MqttProtocolVersion.V500) > _options.MaximumPacketSize)
                {
                    throw new InvalidOperationException(
                        "The outbound MQTT packet exceeds the broker maximum packet size.");
                }
            }

            MqttZeroMessageLease lease = MqttZeroMessageLease.CopyFrom(
                context.Topic,
                context.Properties,
                context.Payload,
                context.QualityOfServiceLevel,
                context.Retain,
                context.Properties.MessageExpiryInterval,
                null,
                _arrayPool,
                propertyLength);
            lease.SetExpiresAt(CalculateMessageExpiresAt(context.Properties.MessageExpiryInterval));
            lease.PacketIdentifier = packetIdentifier;
            try
            {
                if (lease.RetainFlag)
                {
                    await StoreRetainedMessageAsync(lease, cancellationToken).ConfigureAwait(false);
                }

                int deliveryCount = await RouteToSubscribersAsync(
                    sender,
                    null,
                    lease,
                    sender != null &&
                        lease.QualityOfServiceLevel ==
                            MqttQualityOfServiceLevel.AtLeastOnce &&
                        !_messageStore.IsEnabled,
                    cancellationToken,
                    publisherShardId).ConfigureAwait(false);
                if (deliveryCount == 0 && _deliveryObservers.Length > 0)
                {
                    await NotifyNotConsumedAsync(null, lease, cancellationToken).ConfigureAwait(false);
                }

                if (sender != null &&
                    lease.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtLeastOnce)
                {
                    MqttZeroBrokerClientConnection? senderConnection =
                        sender.Connection;

                    if (senderConnection != null)
                    {
                        await senderConnection.SendPubAckAsync(
                            lease.PacketIdentifier,
                            MqttReasonCode.Success,
                            cancellationToken).ConfigureAwait(false);
                    }
                }
            }
            finally
            {
                lease.Release();
            }
        }
        finally
        {
            context.Release();
        }
    }

    /// <summary>
    /// 创建消息租约。
    /// </summary>
    /// <param name="connection">连接。</param>
    /// <param name="view">对应的 view。</param>
    /// <returns>对应的结果。</returns>
    internal MqttZeroMessageLease CreateMessageLease(
        MqttZeroBrokerClientConnection connection,
        MqttZeroPublishView view)
    {
        if (TryCreateMessageLease(
                connection,
                view,
                out MqttZeroMessageLease? lease,
                out MqttReasonCode reasonCode))
        {
            return lease;
        }

        throw new InvalidOperationException(
            $"The inbound MQTT PUBLISH is invalid: {reasonCode}.");
    }

    /// <summary>
    /// 尝试Create消息租约。
    /// </summary>
    /// <param name="connection">连接。</param>
    /// <param name="view">对应的 view。</param>
    /// <param name="lease">租约。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <returns>成功时为 <see langword="true"/>；否则为 <see langword="false"/>。</returns>
    internal bool TryCreateMessageLease(
        MqttZeroBrokerClientConnection connection,
        MqttZeroPublishView view,
        [NotNullWhen(true)] out MqttZeroMessageLease? lease,
        out MqttReasonCode reasonCode)
    {
        lease = null;
        reasonCode = MqttReasonCode.Success;
        MqttPublishPropertyLayout propertyLayout = view.PropertyLayout;
        if (!propertyLayout.IsValid ||
            propertyLayout.HasSubscriptionIdentifier)
        {
            reasonCode = MqttReasonCode.ProtocolError;
            return false;
        }

        if (propertyLayout.PayloadFormatIndicator == MqttPayloadFormatIndicator.Utf8 &&
            !MqttZeroProtocolValidator.IsValidUtf8(view.Payload))
        {
            reasonCode = MqttReasonCode.PayloadFormatInvalid;
            return false;
        }

        ReadOnlySequence<byte> topic = view.Topic;
        if (view.TopicAlias.HasValue)
        {
            ushort alias = view.TopicAlias.Value;
            if (alias == 0 || alias > _options.TopicAliasMaximum)
            {
                reasonCode = MqttReasonCode.TopicAliasInvalid;
                return false;
            }

            if (!topic.IsEmpty)
            {
                connection.SetInboundTopicAlias(alias, topic);
            }
            else if (connection.TryGetInboundTopicAlias(alias, out ReadOnlyMemory<byte> mappedTopic))
            {
                topic = new ReadOnlySequence<byte>(mappedTopic);
            }
            else
            {
                reasonCode = MqttReasonCode.TopicAliasInvalid;
                return false;
            }
        }
        else if (topic.IsEmpty)
        {
            reasonCode = MqttReasonCode.ProtocolError;
            return false;
        }

        if (propertyLayout.HasTopicAlias)
        {
            // Topic aliases are connection-local and must not be forwarded.
            if (!MqttPublishPropertiesCodec.TryDecode(
                    view.Properties,
                    out MqttPublishProperties decodedProperties,
                    out _,
                    out _))
            {
                reasonCode = MqttReasonCode.ProtocolError;
                return false;
            }

            lease = MqttZeroMessageLease.CopyFrom(
                topic,
                decodedProperties,
                view.Payload,
                view.QualityOfServiceLevel,
                view.Retain,
                view.MessageExpiryInterval,
                null,
                _arrayPool);
        }
        else
        {
            lease = MqttZeroMessageLease.BorrowFrom(
                topic,
                view.Properties,
                view.Payload,
                view.QualityOfServiceLevel,
                view.Retain,
                view.MessageExpiryInterval,
                null,
                _arrayPool);
        }

        lease.SetExpiresAt(CalculateMessageExpiresAt(view.MessageExpiryInterval));
        lease.PacketIdentifier = view.PacketIdentifier;
        return true;
    }

    /// <summary>
    /// 路由发布租约。
    /// </summary>
    /// <param name="sender">对应的 sender。</param>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <param name="suppressPublisherAck">suppressPublisher确认。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal ValueTask RoutePublishLeaseAsync(
        MqttZeroSessionState sender,
        MqttZeroBrokerClientConnection senderConnection,
        MqttZeroMessageLease lease,
        CancellationToken cancellationToken,
        bool suppressPublisherAck = false)
    {
        MqttZeroShardSet? shards = Volatile.Read(ref _shardSet);
        if (shards == null || shards[sender.ShardId].IsCurrent)
        {
            return RoutePublishLeaseCurrentShardAsync(
                sender,
                senderConnection,
                lease,
                suppressPublisherAck,
                cancellationToken);
        }

        return RoutePublishLeaseOnShardAsync(
            shards[sender.ShardId],
            sender,
            senderConnection,
            lease,
            suppressPublisherAck,
            cancellationToken);
    }

    /// <summary>
    /// 路由发布租约当前分片。
    /// </summary>
    /// <param name="sender">对应的 sender。</param>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="suppressPublisherAck">suppressPublisher确认。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private ValueTask RoutePublishLeaseCurrentShardAsync(
        MqttZeroSessionState sender,
        MqttZeroBrokerClientConnection senderConnection,
        MqttZeroMessageLease lease,
        bool suppressPublisherAck,
        CancellationToken cancellationToken)
    {
        EnsureSessionShard(
            sender,
            nameof(RoutePublishLeaseAsync));
        if (!_sessionStore.IsEnabled &&
            !_messageStore.IsEnabled &&
            !_retainedMessageStore.IsEnabled &&
            _enqueueInterceptors.Length == 0 &&
            _deliveryObservers.Length == 0)
        {
            return RoutePublishLeaseFastAsync(
                sender,
                senderConnection,
                lease,
                suppressPublisherAck,
                cancellationToken);
        }

        return RoutePublishLeaseCoreAsync(
            sender,
            senderConnection,
            lease,
            null,
            cancellationToken);
    }

    /// <summary>
    /// 路由发布租约On分片。
    /// </summary>
    /// <param name="shard">分片。</param>
    /// <param name="sender">对应的 sender。</param>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="suppressPublisherAck">suppressPublisher确认。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask RoutePublishLeaseOnShardAsync(
        MqttZeroEventLoop shard,
        MqttZeroSessionState sender,
        MqttZeroBrokerClientConnection senderConnection,
        MqttZeroMessageLease lease,
        bool suppressPublisherAck,
        CancellationToken cancellationToken)
    {
        await shard.InvokeAsync(
            async token =>
            {
                await RoutePublishLeaseCurrentShardAsync(
                    sender,
                    senderConnection,
                    lease,
                    suppressPublisherAck,
                    token).ConfigureAwait(false);
                return true;
            },
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Prepare发布Dispatch。
    /// </summary>
    /// <param name="sender">对应的 sender。</param>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    internal async ValueTask<MqttZeroPreparedPublish> PreparePublishForDispatchAsync(
        MqttZeroSessionState sender,
        MqttZeroBrokerClientConnection senderConnection,
        MqttZeroMessageLease lease,
        CancellationToken cancellationToken)
    {
        if (lease.ExpiresAt.HasValue &&
            lease.ExpiresAt.Value <= _timeProvider.GetUtcNow())
        {
            return new MqttZeroPreparedPublish(
                null,
                MqttZeroInterceptionResult.Consume,
                MqttReasonCode.Success,
                false);
        }

        if (_publishInterceptors.Length == 0)
        {
            lease.EnsureOwned();
            return new MqttZeroPreparedPublish(
                lease,
                MqttZeroInterceptionResult.Continue,
                MqttReasonCode.Success,
                true);
        }

        MqttZeroPublishContext context = MqttZeroPublishContext.Rent();
        context.Topic = new ReadOnlySequence<byte>(lease.Topic);
        context.Payload = new ReadOnlySequence<byte>(lease.Payload);
        if (!MqttPublishPropertiesCodec.TryDecode(
                lease.Properties.Length == 0
                    ? ReadOnlySequence<byte>.Empty
                    : new ReadOnlySequence<byte>(lease.Properties),
                out MqttPublishProperties properties,
                out _,
                out _))
        {
            context.Release();
            throw new InvalidOperationException(
                "The MQTT PUBLISH properties are invalid.");
        }

        context.Properties = properties;
        context.QualityOfServiceLevel = lease.QualityOfServiceLevel;
        context.Retain = lease.RetainFlag;
        context.Sender = senderConnection.ConnectedClient;
        try
        {
            MqttZeroInterceptionResult interception =
                await RunPublishInterceptorsAsync(context, cancellationToken)
                    .ConfigureAwait(false);
            if (interception != MqttZeroInterceptionResult.Continue)
            {
                return new MqttZeroPreparedPublish(
                    null,
                    interception,
                    context.ResultReasonCode,
                    false,
                    context.ReasonString);
            }

            MqttZeroMessageLease effectiveLease = MqttZeroMessageLease.CopyFrom(
                context.Topic,
                context.Properties,
                context.Payload,
                context.QualityOfServiceLevel,
                context.Retain,
                context.Properties.MessageExpiryInterval,
                lease.SubscriptionIdentifier,
                _arrayPool);
            effectiveLease.SetExpiresAt(
                context.Properties.MessageExpiryInterval ==
                    lease.MessageExpiryInterval
                    ? lease.ExpiresAt
                    : CalculateMessageExpiresAt(
                        context.Properties.MessageExpiryInterval));
            effectiveLease.PacketIdentifier = lease.PacketIdentifier;
            return new MqttZeroPreparedPublish(
                effectiveLease,
                MqttZeroInterceptionResult.Continue,
                MqttReasonCode.Success,
                false);
        }
        finally
        {
            context.Release();
        }
    }

    /// <summary>
    /// 路由Prepared租约。
    /// </summary>
    /// <param name="sender">对应的 sender。</param>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    internal async ValueTask RoutePreparedLeaseAsync(
        MqttZeroSessionState sender,
        MqttZeroBrokerClientConnection? senderConnection,
        MqttZeroMessageLease lease,
        CancellationToken cancellationToken)
    {
        if (lease.RetainFlag)
        {
            await StoreRetainedMessageAsync(
                lease,
                cancellationToken).ConfigureAwait(false);
        }

        int deliveryCount = await RouteToSubscribersAsync(
            sender,
            senderConnection,
            lease,
            // 未启用消息存储时投递只需按分片顺序调度即可；
            // 若在这里等待其它分片完成，多个分片会互相等待形成死锁。
            scheduleWithoutWaiting: !_messageStore.IsEnabled,
            cancellationToken).ConfigureAwait(false);
        if (deliveryCount == 0 && _deliveryObservers.Length > 0)
        {
            await NotifyNotConsumedAsync(
                senderConnection?.ConnectedClient,
                lease,
                cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// 路由发布租约。
    /// </summary>
    /// <param name="sender">对应的 sender。</param>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="resultHolder">结果Holder。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>表示异步操作的任务。</returns>
    private async ValueTask RoutePublishLeaseCoreAsync(
        MqttZeroSessionState sender,
        MqttZeroBrokerClientConnection senderConnection,
        MqttZeroMessageLease lease,
        MqttReasonCode[]? resultHolder,
        CancellationToken cancellationToken)
    {
        MqttZeroMessageLease effectiveLease = lease;
        bool ownsEffectiveLease = false;
        if (lease.ExpiresAt.HasValue &&
            lease.ExpiresAt.Value <= _timeProvider.GetUtcNow())
        {
            if (lease.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtLeastOnce)
            {
                await senderConnection.SendPubAckAsync(
                    lease.PacketIdentifier,
                    MqttReasonCode.Success,
                    cancellationToken).ConfigureAwait(false);
            }

            if (resultHolder != null)
            {
                resultHolder[0] = MqttReasonCode.Success;
            }

            return;
        }

        if (_publishInterceptors.Length > 0)
        {
            MqttZeroPublishContext context = MqttZeroPublishContext.Rent();
            context.Topic = new ReadOnlySequence<byte>(lease.Topic);
            context.Payload = new ReadOnlySequence<byte>(lease.Payload);
            if (!MqttPublishPropertiesCodec.TryDecode(
                    lease.Properties.Length == 0
                        ? ReadOnlySequence<byte>.Empty
                        : new ReadOnlySequence<byte>(lease.Properties),
                    out MqttPublishProperties properties,
                    out _,
                    out _))
            {
                context.Release();
                throw new InvalidOperationException(
                    "The MQTT PUBLISH properties are invalid.");
            }

            context.Properties = properties;
            context.QualityOfServiceLevel = lease.QualityOfServiceLevel;
            context.Retain = lease.RetainFlag;
            context.Sender = senderConnection.ConnectedClient;
            try
            {
                MqttZeroInterceptionResult interception =
                    await RunPublishInterceptorsAsync(context, cancellationToken)
                        .ConfigureAwait(false);
                if (interception != MqttZeroInterceptionResult.Continue)
                {
                    MqttReasonCode reasonCode = await RejectPublishAsync(
                        senderConnection,
                        lease,
                        interception,
                        context,
                        suppressPublisherAck: false,
                        cancellationToken)
                        .ConfigureAwait(false);
                    if (resultHolder != null)
                    {
                        resultHolder[0] = reasonCode;
                    }

                    return;
                }

                effectiveLease = MqttZeroMessageLease.CopyFrom(
                    context.Topic,
                    context.Properties,
                    context.Payload,
                    context.QualityOfServiceLevel,
                    context.Retain,
                    context.Properties.MessageExpiryInterval,
                    lease.SubscriptionIdentifier,
                    _arrayPool);
                effectiveLease.SetExpiresAt(
                    context.Properties.MessageExpiryInterval ==
                        lease.MessageExpiryInterval
                        ? lease.ExpiresAt
                        : CalculateMessageExpiresAt(
                            context.Properties.MessageExpiryInterval));
                effectiveLease.PacketIdentifier = lease.PacketIdentifier;
                ownsEffectiveLease = true;
            }
            finally
            {
                context.Release();
            }
        }

        try
        {
            if (effectiveLease.RetainFlag)
            {
                await StoreRetainedMessageAsync(
                    effectiveLease,
                    cancellationToken).ConfigureAwait(false);
            }

            int deliveryCount = await RouteToSubscribersAsync(
                sender,
                senderConnection,
                effectiveLease,
                effectiveLease.QualityOfServiceLevel ==
                    MqttQualityOfServiceLevel.AtLeastOnce &&
                    !_messageStore.IsEnabled,
                cancellationToken).ConfigureAwait(false);
            if (deliveryCount == 0 && _deliveryObservers.Length > 0)
            {
                await NotifyNotConsumedAsync(
                    senderConnection.ConnectedClient,
                    effectiveLease,
                    cancellationToken).ConfigureAwait(false);
            }
            if (effectiveLease.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtLeastOnce)
            {
                await senderConnection.SendPubAckAsync(
                    effectiveLease.PacketIdentifier,
                    MqttReasonCode.Success,
                    cancellationToken).ConfigureAwait(false);
            }

            if (resultHolder != null)
            {
                resultHolder[0] = MqttReasonCode.Success;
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

    /// <summary>
    /// 解析主题别名。
    /// </summary>
    /// <param name="connection">连接。</param>
    /// <param name="packet">报文。</param>
    private void ResolveTopicAlias(
        MqttZeroBrokerClientConnection connection,
        MqttPublishPacket packet)
    {
        if (!packet.TopicAlias.HasValue)
        {
            if (packet.TopicName.IsEmpty)
            {
                throw new InvalidOperationException("The PUBLISH topic is empty.");
            }

            return;
        }

        ushort alias = packet.TopicAlias.Value;
        if (alias == 0 || alias > _options.TopicAliasMaximum)
        {
            throw new InvalidOperationException("The PUBLISH topic alias is invalid.");
        }

        if (!packet.TopicName.IsEmpty)
        {
            connection.SetInboundTopicAlias(alias, packet.TopicName);
            return;
        }

        if (!connection.TryGetInboundTopicAlias(alias, out ReadOnlyMemory<byte> topic))
        {
            throw new InvalidOperationException("The PUBLISH topic alias is unknown.");
        }

        packet.TopicName = new ReadOnlySequence<byte>(topic);
    }

}
