using MqttZero.Protocol;

namespace MqttZero.Tests.Protocol;

public sealed class MqttZeroPublishHandshakeTests
{
    [Theory]
    [InlineData(MqttQualityOfServiceLevel.AtMostOnce, 0)]
    [InlineData(MqttQualityOfServiceLevel.AtLeastOnce, 0)]
    [InlineData(MqttQualityOfServiceLevel.ExactlyOnce, 1)]
    public void InitialStageFollowsTheQualityOfService(
        MqttQualityOfServiceLevel qualityOfServiceLevel,
        int expectedStageValue)
    {
        Assert.Equal(
            (MqttZeroPublishAcknowledgementStage)expectedStageValue,
            MqttZeroPublishHandshake.InitialStage(qualityOfServiceLevel));
    }
}
