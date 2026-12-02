using MqttZero.Server.Storage;
using System.Reflection;

namespace MqttZero.Tests.Storage
{
    public sealed class StoreSurfaceTests
    {
        [Fact]
        public void MessageStoreExposesOnlyTheSupportedMembers()
        {
            string[] methodNames = typeof(IMqttZeroMessageStore)
                .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                .Where(static method => !method.IsSpecialName)
                .Select(static method => method.Name)
                .Order(StringComparer.Ordinal)
                .ToArray();
            Assert.Equal(
                [
                    "DeleteByClientAsync",
                    "DeleteInboundQos2Async",
                    "DeleteMessageAsync",
                    "LoadAllAsync",
                    "ReplaceQueuedAsync",
                    "SaveAsync",
                    "TransitionQueuedToOutboundAsync"
                ],
                methodNames);
            Assert.Equal(
                ["IsEnabled"],
                typeof(IMqttZeroMessageStore)
                    .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                    .Select(static property => property.Name)
                    .ToArray());
            Assert.DoesNotContain(
                typeof(IMqttZeroMessageStore)
                    .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                    .Where(static method => !method.IsSpecialName),
                static method => method.GetMethodBody() != null);
        }

        [Fact]
        public void RetainedStoreExposesOnlyTheSupportedMembers()
        {
            string[] methodNames = typeof(IMqttZeroRetainedMessageStore)
                .GetMethods(BindingFlags.Public | BindingFlags.Instance)
                .Where(static method => !method.IsSpecialName)
                .Select(static method => method.Name)
                .Order(StringComparer.Ordinal)
                .ToArray();
            Assert.Equal(
                ["DeleteAsync", "LoadAllAsync", "SaveAsync"],
                methodNames);
            Assert.Equal(
                ["IsEnabled"],
                typeof(IMqttZeroRetainedMessageStore)
                    .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                    .Select(static property => property.Name)
                    .ToArray());
        }
    }
}
