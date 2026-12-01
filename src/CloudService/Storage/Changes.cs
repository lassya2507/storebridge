using System.Diagnostics.CodeAnalysis;
using CloudService.Ingest;
using Npgsql;
using NpgsqlTypes;

namespace CloudService.Storage;

/// <summary>
/// The notice that a store's data changed (ADR 016, decision 4): PostgreSQL's NOTIFY on one channel,
/// sent inside the transaction that changed the data, so it is delivered only if that transaction
/// commits. It names the panel and the store, "alerts STORE-001", and carries no data: the page
/// re-reads through the API. The consumer sends it; the dashboard listens. Python equivalent: psycopg's
/// <c>conn.notifies()</c>.
/// </summary>
public static class Changes
{
    public const string Channel = "storebridge_changes";

    /// <summary>The alerts panel: new rows in <c>alerts</c>.</summary>
    public const string Alerts = "alerts";

    /// <summary>The panels that read events (the coolers): new rows in <c>events</c>.</summary>
    public const string Events = "events";

    /// <summary>Every panel a notice may name. A page re-reads each of them after the listener reconnects.</summary>
    public static IReadOnlyList<string> Panels { get; } = [Alerts, Events];

    /// <summary>One notice per store, delivered when <paramref name="transaction"/> commits and never if it rolls back.</summary>
    public static async Task NotifyAsync(NpgsqlTransaction transaction, string panel, IReadOnlyCollection<string> stores, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(stores);
        if (!Panels.Contains(panel))
        {
            throw new ArgumentException($"no panel {panel}", nameof(panel));
        }
        if (stores.Count == 0)
        {
            return;
        }
        await using var command = new NpgsqlCommand("SELECT pg_notify($1, $2 || ' ' || s) FROM unnest($3) AS s", transaction.Connection, transaction);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Channel });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = panel });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = stores.ToArray() });
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The panel and store a notice names; false for anything else. Any login may send a notice
    /// (PostgreSQL has no privilege for NOTIFY), so its text is checked like any other input.
    /// </summary>
    public static bool TryRead(string? payload, [NotNullWhen(true)] out string? panel, [NotNullWhen(true)] out string? store)
    {
        (panel, store) = (null, null);
        var parts = payload?.Split(' ', 2);
        if (parts is not [var p, var s] || !Panels.Contains(p) || !EnvelopeReader.IsId(s))
        {
            return false;
        }
        (panel, store) = (p, s);
        return true;
    }
}
