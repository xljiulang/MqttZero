using MqttZero.Server.Interceptors;
using MqttZero.Memory;
using MqttZero.Protocol;
using MqttZero.Server.Clients;

using MqttZero.Server.Memory;

namespace MqttZero.Server;

/// <summary>
/// MQTT 5 Broker 主体，按连接、会话、路由、投递与生命周期拆成多个分部文件。
/// </summary>
internal sealed partial class MqttZeroBroker
{
    /// <summary>
    /// 运行发布Interceptors。
    /// </summary>
    /// <param name="context">上下文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<MqttZeroInterceptionResult> RunPublishInterceptorsAsync(
        MqttZeroPublishContext context,
        CancellationToken cancellationToken)
    {
        for (int index = 0; index < _publishInterceptors.Length; index++)
        {
            MqttZeroInterceptionResult result = await _publishInterceptors[index]
                .InterceptAsync(context, cancellationToken)
                .ConfigureAwait(false);
            if (result != MqttZeroInterceptionResult.Continue)
            {
                return result;
            }
        }

        return MqttZeroInterceptionResult.Continue;
    }

    /// <summary>
    /// 运行订阅Interceptors。
    /// </summary>
    /// <param name="context">上下文。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>异步操作的结果。</returns>
    private async ValueTask<MqttZeroInterceptionResult> RunSubscribeInterceptorsAsync(
        MqttZeroSubscribeContext context,
        CancellationToken cancellationToken)
    {
        for (int index = 0; index < _subscribeInterceptors.Length; index++)
        {
            MqttZeroInterceptionResult result = await _subscribeInterceptors[index]
                .InterceptAsync(context, cancellationToken)
                .ConfigureAwait(false);
            if (result != MqttZeroInterceptionResult.Continue)
            {
                return result;
            }
        }

        return MqttZeroInterceptionResult.Continue;
    }

    /// <summary>
    /// 拒绝已准备发布的请求。
    /// </summary>
    /// <param name="senderConnection">sender连接。</param>
    /// <param name="lease">租约。</param>
    /// <param name="prepared">已准备发布。</param>
    /// <param name="suppressPublisherAck">suppressPublisher确认。</param>
    /// <param name="cancellationToken">取消令牌。</param>
    /// <returns>拒绝时使用的原因代码。</returns>
    private static async ValueTask<MqttReasonCode> RejectPreparedPublishAsync(
        MqttZeroBrokerClientConnection senderConnection,
        MqttZeroMessageLease lease,
        MqttZeroPreparedPublish prepared,
        bool suppressPublisherAck,
        CancellationToken cancellationToken)
    {
        if (prepared.Expired)
        {
            if (!suppressPublisherAck &&
                lease.QualityOfServiceLevel ==
                    MqttQualityOfServiceLevel.AtLeastOnce)
            {
                await senderConnection.SendPubAckAsync(
                    lease.PacketIdentifier,
                    MqttReasonCode.Success,
                    cancellationToken).ConfigureAwait(false);
            }
        }
        else if (prepared.Result == MqttZeroInterceptionResult.CloseConnection)
        {
            await senderConnection.CloseAsync(
                prepared.ReasonCode == MqttReasonCode.Success
                    ? MqttReasonCode.NotAuthorized
                    : prepared.ReasonCode,
                prepared.ReasonString,
                cancellationToken).ConfigureAwait(false);
        }
        else if (!suppressPublisherAck &&
            lease.QualityOfServiceLevel == MqttQualityOfServiceLevel.AtLeastOnce)
        {
            await senderConnection.SendPubAckWithReasonAsync(
                lease.PacketIdentifier,
                prepared.ReasonCode,
                prepared.ReasonString,
                cancellationToken).ConfigureAwait(false);
        }

        return prepared.ReasonCode;
    }
}
