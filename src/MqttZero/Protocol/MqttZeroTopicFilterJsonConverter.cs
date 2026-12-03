using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace MqttZero.Protocol;

/// <summary>
/// 把主题过滤器序列化为字符串。
/// </summary>
internal sealed class MqttZeroTopicFilterJsonConverter
    : JsonConverter<MqttZeroTopicFilter>
{
    /// <inheritdoc />
    public override MqttZeroTopicFilter Read(
        ref Utf8JsonReader reader,
        Type typeToConvert,
        JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException("Expected a JSON string for MQTT topic filter.");
        }

        string value = reader.GetString() ??
            throw new JsonException("MQTT topic filter cannot be null.");
        try
        {
            return MqttZeroTopicFilter.Parse(
                value,
                CultureInfo.InvariantCulture);
        }
        catch (FormatException exception)
        {
            throw new JsonException(
                $"'{value}' is not a valid MQTT topic filter.",
                exception);
        }
    }

    /// <inheritdoc />
    public override void Write(
        Utf8JsonWriter writer,
        MqttZeroTopicFilter value,
        JsonSerializerOptions options)
    {
        writer.WriteStringValue(value.Value);
    }
}
