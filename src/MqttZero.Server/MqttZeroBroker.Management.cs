using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Retained;
using MqttZero.Server.Routing;
using MqttZero.Server.Scheduling;
using MqttZero.Server.Sessions;
using MqttZero.Server.Clients;
using MqttZero.Server.Egress;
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
    /// 获取已连接客户端在某一时刻的快照。
    /// </summary>
    /// <returns>The connected client snapshots.</returns>
    public IReadOnlyList<MqttZeroClientSnapshot> GetClientSnapshots()
    {
        List<MqttZeroClientSnapshot> clients = [];
        foreach (MqttZeroSessionState session in _sessions.Values)
        {
            MqttZeroClientConnection? connection =
                session.Connection;

            if (connection == null ||
                connection.IsClosed ||
                connection.ConnectedClient == null)
            {
                continue;
            }

            clients.Add(new MqttZeroClientSnapshot
            {
                ClientId = session.ClientId,
                UserName = connection.ClientInfo.UserName,
                RemoteEndPoint = connection.RemoteEndPoint,
                IsSecure = connection.IsSecure,
                IsWebSocket = connection.IsWebSocket,
                ProtocolVersion = connection.ClientInfo.ProtocolVersion,
                SubscriptionCount = session.Subscriptions.Count,
                Statistics = connection.GetStatistics()
            });
        }

        return clients;
    }

    /// <summary>
    /// 获取全部已保存会话的快照。
    /// </summary>
    /// <returns>The session snapshots.</returns>
    public IReadOnlyList<MqttZeroSessionSnapshot> GetSessionSnapshots()
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        List<MqttZeroSessionSnapshot> snapshots = [];
        foreach (MqttZeroSessionState session in _sessions.Values)
        {
            snapshots.Add(session.CreateSnapshot(now));
        }

        return snapshots;
    }

    /// <summary>
    /// 获取保留消息的元数据快照。
    /// </summary>
    /// <returns>The retained message snapshots.</returns>
    public IReadOnlyList<MqttZeroRetainedMessageSnapshot> GetRetainedMessageSnapshots()
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        List<MqttZeroRetainedMessageSnapshot> messages = [];
        foreach (KeyValuePair<string, MqttZeroRetainedMessage> pair in _retainedMessages)
        {
            MqttZeroRetainedMessage message = pair.Value;
            if (message.ExpiresAt.HasValue && message.ExpiresAt.Value <= now)
            {
                continue;
            }

            messages.Add(new MqttZeroRetainedMessageSnapshot
            {
                Topic = Encoding.UTF8.GetString(message.Topic.Span),
                PayloadLength = message.Payload.Length,
                QualityOfServiceLevel = message.QualityOfServiceLevel
            });
        }

        return messages;
    }

    /// <summary>
    /// 发布一条服务端发起的消息给匹配的订阅者。
    /// </summary>
    /// <param name="message">The message to publish.</param>
    /// <param name="cancellationToken">A token that cancels the operation.</param>
    /// <returns>A task representing the publish operation.</returns>
    public async ValueTask PublishAsync(
        MqttZeroPublishMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentException.ThrowIfNullOrWhiteSpace(message.Topic);
        if (State != MqttZeroBrokerState.Running)
        {
            throw new InvalidOperationException("The MQTTZero broker is not running.");
        }

        ReadOnlySequence<byte> topic = MqttZeroServerTopicEncoder.EncodeTopic(
            message.Topic,
            nameof(message));
        MqttZeroProtocolValidator.ValidatePublishProperties(
            message.Properties,
            nameof(message));

        if (message.Properties.PayloadFormatIndicator ==
                MqttPayloadFormatIndicator.Utf8 &&
            !MqttZeroProtocolValidator.IsValidUtf8(message.Payload))
        {
            throw new ArgumentException("The MQTT payload is not valid UTF-8.", nameof(message));
        }

        MqttPublishPacket packet = new()
        {
            TopicName = topic,
            Payload = message.Payload,
            Properties = message.Properties,
            QualityOfServiceLevel = message.QualityOfServiceLevel,
            Retain = message.Retain
        };
        ReadOnlySequence<byte> properties = MqttPublishPropertiesCodec.Encode(
            packet.Properties);
        MqttZeroPublishView view = new(
            topic,
            properties,
            message.Payload,
            message.QualityOfServiceLevel,
            0,
            false,
            message.Retain,
            packet.Properties.MessageExpiryInterval,
            null,
            null);
        if (MqttPublishPacketCodec.GetEncodedLength(
                view,
                MqttProtocolVersion.V500) > _options.MaxPacketSize)
        {
            throw new InvalidOperationException(
                "The outbound MQTT packet exceeds the broker maximum packet size.");
        }

        await RoutePublishAsync(null, packet, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// 获取 Broker 可接受的最大 MQTT 报文大小。
    /// </summary>
    public int MaximumPacketSize
    {
        get
        {
            return _options.MaxPacketSize;
        }
    }

    /// <summary>
    /// 断开指定的已连接客户端。
    /// </summary>
    /// <param name="clientId">The client identifier.</param>
    /// <param name="reasonCode">The DISCONNECT reason code.</param>
    /// <param name="cancellationToken">A token that cancels the operation.</param>
    /// <returns><see langword="true"/> when a connected client was found.</returns>
    public ValueTask<bool> TryDisconnectClientAsync(
        string clientId,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        if (!_sessions.TryGetValue(clientId, out MqttZeroSessionState? session))
        {
            return ValueTask.FromResult(false);
        }

        return InvokeOnSessionShardAsync(
            session,
            token => DisconnectClientCoreAsync(
                session,
                reasonCode,
                token),
            cancellationToken);
    }

    /// <summary>
    /// 断开客户端。
    /// </summary>
    /// <param name="session">会话。</param>
    /// <param name="reasonCode">原因代码。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<bool> DisconnectClientCoreAsync(
        MqttZeroSessionState session,
        MqttReasonCode reasonCode,
        CancellationToken cancellationToken)
    {
        MqttZeroShardOwnership.EnsureCurrent(
            session.ShardId,
            nameof(DisconnectClientCoreAsync),
            _fanoutDiagnostics);
        MqttZeroClientConnection? connection =
            session.Connection;

        if (connection == null || connection.IsClosed)
        {
            return false;
        }

        MqttZeroSessionEgress? pump = session.TakeEgress();
        await StopEgressAsync(pump).ConfigureAwait(false);
        await connection.CloseAsync(reasonCode, cancellationToken).ConfigureAwait(false);
        return true;
    }
}

