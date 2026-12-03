using MqttZero.Protocol;

namespace MqttZero.Client.Tests;

public sealed class MqttZeroClientOptionsTests
{
    [Fact]
    public void DefaultsToMqtt5()
    {
        MqttZeroClientOptions options = new();

        Assert.Equal(MqttProtocolVersion.V500, options.ProtocolVersion);
    }

    [Fact]
    public void AcceptsAValidConfiguration()
    {
        MqttZeroClientOptionsValidator.Validate(CreateValid());
    }

    [Fact]
    public void RejectsMissingEndPoint()
    {
        MqttZeroClientOptions options = CreateValid();
        options.EndPoint = null;
        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsUnknownProtocolVersion()
    {
        MqttZeroClientOptions options = CreateValid();
        options.ProtocolVersion = MqttProtocolVersion.Unknown;
        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RequiresClientIdWhenSessionIsPersistent()
    {
        MqttZeroClientOptions options = CreateValid();
        options.ClientId = null;
        options.CleanStart = false;
        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsEmptyClientIdWhenSessionIsPersistent()
    {
        MqttZeroClientOptions options = CreateValid();
        options.ClientId = string.Empty;
        options.CleanStart = false;

        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsInvalidUtf16ClientId()
    {
        MqttZeroClientOptions options = CreateValid();
        options.ClientId = $"client-{(char)0xD800}";

        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsInvalidUtf16UserName()
    {
        MqttZeroClientOptions options = CreateValid();
        options.UserName = $"user-{(char)0xD800}";

        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsInvalidUtf16WillContentType()
    {
        MqttZeroClientOptions options = CreateValid();
        options.Will = new MqttZeroClientWillOptions
        {
            Topic = "test/will",
            ContentType = $"text-{(char)0xD800}"
        };

        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsSessionExpiryBeyondProtocolRange()
    {
        MqttZeroClientOptions options = CreateValid();
        options.SessionExpiryInterval = TimeSpan.FromSeconds(
            (double)uint.MaxValue + 1);

        Assert.Throws<ArgumentOutOfRangeException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsInvalidUtf8WillPayload()
    {
        MqttZeroClientOptions options = CreateValid();
        options.Will = new MqttZeroClientWillOptions
        {
            Topic = "test/will",
            Payload = new byte[] { 0xC3, 0x28 },
            PayloadFormatIndicator = MqttPayloadFormatIndicator.Utf8
        };

        Assert.Throws<ArgumentException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsZeroInflightWindow()
    {
        MqttZeroClientOptions options = CreateValid();
        options.MaxInflightPublishes = 0;
        Assert.Throws<ArgumentOutOfRangeException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsNegativeKeepAlive()
    {
        MqttZeroClientOptions options = CreateValid();
        options.KeepAlive = TimeSpan.FromSeconds(-1);
        Assert.Throws<ArgumentOutOfRangeException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsV5WillPayloadFormatIndicatorForV311()
    {
        MqttZeroClientOptions options = CreateValid();
        options.ProtocolVersion = MqttProtocolVersion.V311;
        options.Will = new MqttZeroClientWillOptions
        {
            Topic = "test/will",
            PayloadFormatIndicator = MqttPayloadFormatIndicator.Utf8
        };
        Assert.Throws<NotSupportedException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    [Fact]
    public void RejectsV5WillPropertiesForV311()
    {
        MqttZeroClientOptions options = CreateValid();
        options.ProtocolVersion = MqttProtocolVersion.V311;
        options.Will = new MqttZeroClientWillOptions
        {
            Topic = "test/will",
            ContentType = "text/plain"
        };
        Assert.Throws<NotSupportedException>(
            () => MqttZeroClientOptionsValidator.Validate(options));
    }

    private static MqttZeroClientOptions CreateValid()
    {
        return new MqttZeroClientOptions
        {
            EndPoint = new Uri("mqtt://127.0.0.1:1883"),
            ClientId = "options-test",
            ProtocolVersion = MqttProtocolVersion.V500
        };
    }
}
