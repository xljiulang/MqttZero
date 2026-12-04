using MqttZero.Server;
using System.Reflection;

namespace MqttZero.Tests.Broker
{
    public sealed class MqttZeroOptionsValidationTests
    {
        [Theory]
        [InlineData(nameof(MqttZeroOptions.MaxActiveConnections))]
        [InlineData(nameof(MqttZeroOptions.MaxSessions))]
        [InlineData(nameof(MqttZeroOptions.MaxSubscriptionsPerSession))]
        [InlineData(nameof(MqttZeroOptions.MaxInflight))]
        [InlineData(nameof(MqttZeroOptions.MaxAwaitingPubRel))]
        [InlineData(nameof(MqttZeroOptions.MaxMessageQueueLength))]
        [InlineData(nameof(MqttZeroOptions.MaxPacketSize))]
        public void RejectsNonPositiveIntegerLimits(string propertyName)
        {
            MqttZeroOptions options = new();
            PropertyInfo property = typeof(MqttZeroOptions).GetProperty(
                propertyName,
                BindingFlags.Public | BindingFlags.NonPublic |
                    BindingFlags.Instance)!;
            property.SetValue(options, 0);

            ArgumentOutOfRangeException exception =
                Assert.Throws<ArgumentOutOfRangeException>(
                () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(propertyName, exception.ParamName);
        }

        [Theory]
        [InlineData(nameof(MqttZeroOptions.MaxBufferedBytes))]
        [InlineData(nameof(MqttZeroOptions.MaxRetainedBytes))]
        public void RejectsNonPositiveLongLimits(string propertyName)
        {
            MqttZeroOptions options = new();
            PropertyInfo property = typeof(MqttZeroOptions).GetProperty(
                propertyName,
                BindingFlags.Public | BindingFlags.NonPublic |
                    BindingFlags.Instance)!;
            property.SetValue(options, 0L);

            ArgumentOutOfRangeException exception =
                Assert.Throws<ArgumentOutOfRangeException>(
                () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(propertyName, exception.ParamName);
        }

        [Theory]
        [InlineData(nameof(MqttZeroOptions.ConnectTimeout))]
        [InlineData(nameof(MqttZeroOptions.IncompletePacketTimeout))]
        [InlineData(nameof(MqttZeroOptions.KeepAliveCheckInterval))]
        public void RejectsNonPositiveTimeouts(string propertyName)
        {
            MqttZeroOptions options = new();
            PropertyInfo property = typeof(MqttZeroOptions).GetProperty(
                propertyName,
                BindingFlags.Public | BindingFlags.NonPublic |
                    BindingFlags.Instance)!;
            property.SetValue(options, TimeSpan.Zero);

            ArgumentOutOfRangeException exception =
                Assert.Throws<ArgumentOutOfRangeException>(
                () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(propertyName, exception.ParamName);
        }

        [Fact]
        public void RejectsNegativeSessionExpiryLimit()
        {
            MqttZeroOptions options = new()
            {
                MaxSessionExpiryInterval = TimeSpan.FromTicks(-1)
            };

            ArgumentOutOfRangeException exception =
                Assert.Throws<ArgumentOutOfRangeException>(
                () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(
                nameof(MqttZeroOptions.MaxSessionExpiryInterval),
                exception.ParamName);
        }

        [Fact]
        public void AcceptsNullSessionExpiryLimit()
        {
            MqttZeroOptions options = new()
            {
                MaxSessionExpiryInterval = null
            };

            MqttZeroOptionsValidator.Validate(options);
        }

        [Fact]
        public void AcceptsZeroSessionExpiryLimit()
        {
            MqttZeroOptions options = new()
            {
                MaxSessionExpiryInterval = TimeSpan.Zero
            };

            MqttZeroOptionsValidator.Validate(options);
        }

        [Fact]
        public void AcceptsZeroRetainedMessageLimitAsUnlimited()
        {
            MqttZeroOptions options = new()
            {
                MaxRetainedMessages = 0
            };

            MqttZeroOptionsValidator.Validate(options);
        }

        [Fact]
        public void RejectsNegativeRetainedMessageLimit()
        {
            MqttZeroOptions options = new()
            {
                MaxRetainedMessages = -1
            };

            ArgumentOutOfRangeException exception =
                Assert.Throws<ArgumentOutOfRangeException>(
                () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(
                nameof(MqttZeroOptions.MaxRetainedMessages),
                exception.ParamName);
        }

        [Fact]
        public void RejectsInvalidResponseInformation()
        {
            MqttZeroOptions options = new()
            {
                ResponseInformation = "invalid\0response"
            };

            ArgumentException exception = Assert.Throws<ArgumentException>(
                () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(
                nameof(MqttZeroOptions.ResponseInformation),
                exception.ParamName);
        }

        [Fact]
        public void RejectsOversizedResponseInformation()
        {
            MqttZeroOptions options = new()
            {
                ResponseInformation = new string('a', ushort.MaxValue + 1)
            };

            ArgumentException exception = Assert.Throws<ArgumentException>(
                () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(
                nameof(MqttZeroOptions.ResponseInformation),
                exception.ParamName);
        }

        [Theory]
        [InlineData(-1, nameof(MqttZeroOptions.EventLoopShardCount))]
        [InlineData(257, nameof(MqttZeroOptions.EventLoopShardCount))]
        [InlineData(0, nameof(MqttZeroOptions.MaxBufferedBytes))]
        public void RejectsInvalidDirectLimits(
            int value,
            string propertyName)
        {
            MqttZeroOptions options = new();
            if (propertyName == nameof(MqttZeroOptions.EventLoopShardCount))
            {
                options.EventLoopShardCount = value;
            }
            else
            {
                options.MaxBufferedBytes = value;
            }

            ArgumentOutOfRangeException exception =
                Assert.Throws<ArgumentOutOfRangeException>(
                    () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(propertyName, exception.ParamName);
        }

        [Fact]
        public void RejectsOutboundBatchBytesAboveBufferBudget()
        {
            MqttZeroOptions options = new()
            {
                MaxBufferedBytes = 1024,
                OutboundBatchBytes = 2048
            };

            ArgumentOutOfRangeException exception =
                Assert.Throws<ArgumentOutOfRangeException>(
                    () => MqttZeroOptionsValidator.Validate(options));
            Assert.Equal(
                nameof(MqttZeroOptions.OutboundBatchBytes),
                exception.ParamName);
        }
    }
}
