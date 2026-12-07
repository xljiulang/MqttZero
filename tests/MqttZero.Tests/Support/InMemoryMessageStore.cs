using MqttZero.Server.Storage;

namespace MqttZero.Tests.Support
{
    /// <summary>
    /// 测试用内存消息存储：保存消息、记录删除、可注入失败。
    /// </summary>
    internal class InMemoryMessageStore : IMqttZeroMessageStore
    {
        private int _failTransition;
        private int _failDeleteInbound;
        private int _failNextDeleteMessage;
        private int _deleteAttempts;
        private int _transitionCalls;

        public List<MqttZeroPersistedMessage> Messages { get; } = [];

        public HashSet<long> DeletedMessageIds { get; } = [];

        public Exception? LoadException { get; init; }

        public bool FailTransition
        {
            get
            {
                return Volatile.Read(ref _failTransition) != 0;
            }
            set
            {
                Volatile.Write(ref _failTransition, value ? 1 : 0);
            }
        }

        public bool FailDeleteInbound
        {
            get
            {
                return Volatile.Read(ref _failDeleteInbound) != 0;
            }
            set
            {
                Volatile.Write(ref _failDeleteInbound, value ? 1 : 0);
            }
        }

        public bool FailNextDeleteMessage
        {
            get
            {
                return Volatile.Read(ref _failNextDeleteMessage) != 0;
            }
            set
            {
                Volatile.Write(ref _failNextDeleteMessage, value ? 1 : 0);
            }
        }

        public int DeleteAttempts
        {
            get
            {
                return Volatile.Read(ref _deleteAttempts);
            }
        }

        public int TransitionCalls
        {
            get
            {
                return Volatile.Read(ref _transitionCalls);
            }
        }

        public virtual bool IsEnabled
        {
            get
            {
                return true;
            }
        }

        public virtual ValueTask<IReadOnlyList<MqttZeroPersistedMessage>> LoadAllAsync(
            CancellationToken cancellationToken)
        {
            if (LoadException != null)
            {
                throw LoadException;
            }

            return ValueTask.FromResult<IReadOnlyList<MqttZeroPersistedMessage>>(
                Messages.ToArray());
        }

        public virtual ValueTask SaveAsync(
            MqttZeroPersistedMessage message,
            CancellationToken cancellationToken)
        {
            Remove(message.ClientId, message.MessageId);
            Messages.Add(message);
            return ValueTask.CompletedTask;
        }

        public virtual ValueTask TransitionQueuedToOutboundAsync(
            string clientId,
            long messageId,
            MqttZeroPersistedMessage message,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _transitionCalls);
            if (FailTransition)
            {
                throw new InvalidOperationException("Transition failed.");
            }

            Remove(clientId, messageId);
            Messages.Add(message);
            return ValueTask.CompletedTask;
        }

        public virtual ValueTask DeleteMessageAsync(
            string clientId,
            long messageId,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _deleteAttempts);
            DeletedMessageIds.Add(messageId);
            if (Interlocked.Exchange(ref _failNextDeleteMessage, 0) != 0)
            {
                throw new InvalidOperationException("Message delete failed.");
            }

            Remove(clientId, messageId);
            return ValueTask.CompletedTask;
        }

        public virtual ValueTask DeleteInboundQos2Async(
            string clientId,
            ushort packetIdentifier,
            CancellationToken cancellationToken)
        {
            if (FailDeleteInbound)
            {
                throw new InvalidOperationException("Delete failed.");
            }

            Messages.RemoveAll(message =>
                message.ClientId == clientId &&
                message.Kind == MqttZeroPersistedMessageKind.InboundQos2AwaitingPubRel &&
                message.PacketIdentifier == packetIdentifier);
            return ValueTask.CompletedTask;
        }

        public virtual ValueTask DeleteByClientAsync(
            string clientId,
            CancellationToken cancellationToken)
        {
            Messages.RemoveAll(message => message.ClientId == clientId);
            return ValueTask.CompletedTask;
        }

        public virtual ValueTask ReplaceQueuedAsync(
            string clientId,
            long replacedMessageId,
            MqttZeroPersistedMessage message,
            CancellationToken cancellationToken)
        {
            Remove(clientId, replacedMessageId);
            Messages.Add(message);
            return ValueTask.CompletedTask;
        }

        private void Remove(string clientId, long messageId)
        {
            Messages.RemoveAll(message =>
                message.ClientId == clientId &&
                message.MessageId == messageId);
        }
    }
}
