using System.Globalization;
using System.Text.Json;
using EdgeAgent.Storage;

namespace EdgeAgent.Sending;

/// <summary>
/// The agent's word to the cloud about what waits at the store (ADR 018): how many events are not
/// yet sent, how many were given up, and when the oldest waiting one was stored. Sent straight to
/// Kafka, never through the outbox: during an outage nothing arrives, and the dashboard says when it
/// last heard; the first status after it says what was waiting. It has no event time
/// (<c>OccurredAtUtc</c>), so it never moves the store's clock the cloud's rules read (ADR 014).
/// Python equivalent: a heartbeat dict sent with the producer, outside the queue.
/// </summary>
public static class AgentStatus
{
    public const string Type = "AgentStatus";
    public const string Connector = "Agent";

    /// <summary>The status message, in the same envelope as an event; its key is unique to this moment.</summary>
    /// <param name="timeZone">The store's time zone as the agent is set (<c>EdgeAgent:StoreTimeZone</c>), so the cloud can check its own.</param>
    public static byte[] Message(string storeId, Backlog backlog, DateTimeOffset now, int everySeconds, string? timeZone)
    {
        ArgumentNullException.ThrowIfNull(backlog);
        var at = now.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);
        var payload = JsonSerializer.Serialize(new Payload(storeId, backlog.Pending, backlog.Dead, backlog.OldestStoredAt, at, everySeconds, timeZone));
        var key = $"agent-status-{now.UtcTicks.ToString(CultureInfo.InvariantCulture)}";
        return OutboxSender.Envelope(new OutboxEvent(0, key, Connector, Type, "agent", payload, at), storeId);
    }

    /// <param name="SentAtUtc">The agent's clock when it sent this; not an event time.</param>
    /// <param name="EverySeconds">How often the agent says this, so the cloud can tell late from quiet.</param>
    /// <param name="TimeZone">The time zone the agent reads the till's times in: the dashboard's sales days and half hours need the same.</param>
    private sealed record Payload(string StoreId, long Pending, long Dead, string? OldestStoredAt, string SentAtUtc, int EverySeconds, string? TimeZone);
}
