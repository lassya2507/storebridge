using System.Text;
using System.Text.Json;

namespace CloudService.Ingest;

/// <summary>One message as read from Kafka: where it was, and its bytes exactly as received.</summary>
/// <param name="TraceParent">Its trace (ADR 020): from its <c>traceparent</c> header, checked; then, once the consumer has
/// started the span that stores it, that span's. Null outside any trace.</param>
public sealed record KafkaMessage(string Topic, int Partition, long Offset, byte[]? Key, byte[]? Value, string? TraceParent = null);

/// <summary>An edge agent's envelope (ADR 011, decision 4), checked. <see cref="Data"/> is the event's own JSON.</summary>
public sealed record Envelope(
    string Key, string StoreId, string Type, string Connector, string Source,
    DateTimeOffset StoredAt, DateTimeOffset? OccurredAt, string Data);

/// <summary>
/// Reads an envelope from a message, or says why it cannot be stored. Every message is untrusted:
/// a store's PC, or anything that can reach the topic, may send anything.
/// </summary>
public static class EnvelopeReader
{
    /// <summary>The envelope version this service reads; the edge's <c>OutboxSender.EnvelopeVersion</c>.</summary>
    public const int Version = 1;

    /// <summary>The longest store ID or event key accepted. The edge's keys are 64 characters.</summary>
    public const int MaxIdLength = 128;

    // A property named twice is refused: otherwise a message could carry two StoreIds, and which
    // one counts would depend on the reader (PostgreSQL's jsonb keeps the last).
    private static readonly JsonDocumentOptions Strict = new() { AllowDuplicateProperties = false, MaxDepth = 64 };

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>The message's Kafka key as a store ID, if it is a valid one; otherwise null.</summary>
    public static string? StoreIdOf(byte[]? kafkaKey)
    {
        if (kafkaKey is null)
        {
            return null;
        }
        try
        {
            var id = StrictUtf8.GetString(kafkaKey);
            return IsId(id) ? id : null;
        }
        catch (ArgumentException)
        {
            return null;
        }
    }

    /// <summary>The envelope, or null with the reason. A reason never quotes the message's content.</summary>
    public static (Envelope? Envelope, string? Reason) Read(byte[]? kafkaKey, byte[]? value)
    {
        var storeKey = StoreIdOf(kafkaKey);
        if (storeKey is null)
        {
            return (null, "the Kafka key is missing or not a valid store ID");
        }
        if (value is null || value.Length == 0)
        {
            return (null, "the message is empty");
        }

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(value, Strict);
        }
        catch (JsonException e)
        {
            return (null, $"not valid JSON (line {e.LineNumber + 1}, byte {e.BytePositionInLine + 1})");
        }

        using (document)
        {
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return (null, "not a JSON object");
            }
            if (!root.TryGetProperty("Version", out var version) || version.ValueKind != JsonValueKind.Number
                || !version.TryGetInt32(out var number))
            {
                return (null, "no envelope Version");
            }
            if (number != Version)
            {
                return (null, $"envelope version {number}; this service reads version {Version}");
            }

            var storeId = Text(root, "StoreId");
            if (!IsId(storeId))
            {
                return (null, $"StoreId missing, over {MaxIdLength} characters, or with control characters");
            }
            if (storeId != storeKey)
            {
                return (null, "StoreId differs from the message's Kafka key");
            }
            var key = Text(root, "Key");
            if (!IsId(key))
            {
                return (null, $"Key missing, over {MaxIdLength} characters, or with control characters");
            }
            var (type, connector, source) = (Text(root, "Type"), Text(root, "Connector"), Text(root, "Source"));
            if (string.IsNullOrEmpty(type) || string.IsNullOrEmpty(connector) || source is null)
            {
                return (null, "Type, Connector or Source missing");
            }
            if (!root.TryGetProperty("StoredAt", out var storedAtJson) || !TryTime(storedAtJson, out var storedAt))
            {
                return (null, "StoredAt is not a time with an offset");
            }

            if (!root.TryGetProperty("Data", out var data) || data.ValueKind != JsonValueKind.Object)
            {
                return (null, "Data is not a JSON object");
            }
            if (data.TryGetProperty("StoreId", out var dataStore) && (dataStore.ValueKind != JsonValueKind.String || dataStore.GetString() != storeId))
            {
                return (null, "Data.StoreId differs from the envelope's StoreId");
            }
            DateTimeOffset? occurredAt = null;
            if (data.TryGetProperty("OccurredAtUtc", out var occurredJson))
            {
                if (!TryTime(occurredJson, out var occurred))
                {
                    return (null, "Data.OccurredAtUtc is not a time with an offset");
                }
                occurredAt = occurred;
            }

            return (new Envelope(key!, storeId!, type, connector, source, storedAt, occurredAt, data.GetRawText()), null);
        }
    }

    private static string? Text(JsonElement root, string name) =>
        root.TryGetProperty(name, out var p) && p.ValueKind == JsonValueKind.String ? p.GetString() : null;

    /// <summary>A valid store ID or key: 1–128 characters, no control characters, no space at either end. The dashboard checks its store IDs with it too.</summary>
    public static bool IsId(string? id) =>
        id is { Length: > 0 and <= MaxIdLength } && !id.Any(char.IsControl) && id.Trim().Length == id.Length;

    /// <summary>An ISO 8601 time that states its offset. One without would be read in the server's zone: a guess.</summary>
    private static bool TryTime(JsonElement value, out DateTimeOffset time)
    {
        time = default;
        return value.ValueKind == JsonValueKind.String && value.GetString() is { Length: > 19 } s
            && (s[^1] == 'Z' || (s[^6] is '+' or '-' && s[^3] == ':'))
            && value.TryGetDateTimeOffset(out time);
    }
}
