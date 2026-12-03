using EdgeAgent.Storage;
using Microsoft.Data.Sqlite;

namespace EdgeAgent.Tests;

/// <summary>
/// Reads what the agent saved in outbox.db through a read-only connection of its own, as the check
/// scripts do. Python equivalent: <c>sqlite3.connect("file:outbox.db?mode=ro", uri=True)</c>.
/// </summary>
internal static class OutboxDb
{
    public sealed record EventRow(string Key, string Connector, string Type, string Source, string Payload);

    public sealed record LedgerRow(string Connector, string Path, string Outcome);

    /// <summary>Every event, in arrival order.</summary>
    public static List<EventRow> Events(string stateFolder) => Query(stateFolder,
        "SELECT key, connector, type, source, payload FROM events ORDER BY seq",
        r => new EventRow(r.GetString(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetString(4)));

    /// <summary>Each event's type, key and stored trace (ADR 020), in arrival order.</summary>
    public static List<(string Type, string Key, string? Trace)> Traces(string stateFolder) => Query(stateFolder,
        "SELECT type, key, trace FROM events ORDER BY seq",
        r => (r.GetString(0), r.GetString(1), r.IsDBNull(2) ? null : r.GetString(2)));

    /// <summary>Every ledger entry, oldest first.</summary>
    public static List<LedgerRow> Ledger(string stateFolder) => Query(stateFolder,
        "SELECT connector, path, outcome FROM files ORDER BY seq",
        r => new LedgerRow(r.GetString(0), r.GetString(1), r.GetString(2)));

    private static List<TRow> Query<TRow>(string stateFolder, string sql, Func<SqliteDataReader, TRow> map)
    {
        using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = Path.Combine(stateFolder, Outbox.FileName),
            Mode = SqliteOpenMode.ReadOnly,
            Pooling = false,
        }.ToString());
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var rows = new List<TRow>();
        while (reader.Read())
        {
            rows.Add(map(reader));
        }
        return rows;
    }
}
