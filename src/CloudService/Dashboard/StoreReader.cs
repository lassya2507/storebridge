using System.Text.Json;
using CloudService.Storage;
using Npgsql;

namespace CloudService.Dashboard;

/// <summary>One alert as the dashboard shows it. Its key is (Rule, AssetId, EvidenceFrom): the page merges by it.</summary>
/// <param name="RaisedAt">Event time: the reading, or the store's clock, that raised it (ADR 014).</param>
/// <param name="CreatedAt">Wall clock: when the cloud stored it.</param>
public sealed record AlertView(
    string Rule, string AssetId, DateTimeOffset EvidenceFrom, DateTimeOffset RaisedAt, string Severity, JsonElement Detail, DateTimeOffset CreatedAt);

/// <summary>
/// Reads one store's rows for the dashboard, logged in as <c>storebridge_reader</c>. Every read is
/// one transaction scoped to one store (<see cref="StoreScope"/>), so PostgreSQL itself returns only
/// that store's rows: the queries have no <c>WHERE store_id</c> of their own (ADR 016, decision 2).
/// </summary>
public sealed class StoreReader(NpgsqlDataSource reader)
{
    /// <summary>The most alerts one read returns. A store-day raises a handful; the page merges by key.</summary>
    public const int AlertLimit = 200;

    private readonly NpgsqlDataSource _reader = reader ?? throw new ArgumentNullException(nameof(reader));

    /// <summary>The store's newest alerts, by when the cloud stored them, so one that arrives late after an outage is still among them.</summary>
    public Task<IReadOnlyList<AlertView>> AlertsAsync(string storeId, CancellationToken ct) => InStoreAsync(storeId, async (connection, tx) =>
    {
        await using var command = new NpgsqlCommand("""
            SELECT rule, asset_id, evidence_from, raised_at, severity, detail::text, created_at
            FROM alerts
            ORDER BY created_at DESC, raised_at DESC, rule, asset_id
            LIMIT $1
            """, connection, tx);
        command.Parameters.Add(new NpgsqlParameter { Value = AlertLimit });
        await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var alerts = new List<AlertView>();
        while (await row.ReadAsync(ct).ConfigureAwait(false))
        {
            using var detail = JsonDocument.Parse(row.GetString(5));
            alerts.Add(new AlertView(row.GetString(0), row.GetString(1), row.GetFieldValue<DateTimeOffset>(2),
                row.GetFieldValue<DateTimeOffset>(3), row.GetString(4), detail.RootElement.Clone(), row.GetFieldValue<DateTimeOffset>(6)));
        }
        return (IReadOnlyList<AlertView>)alerts;
    }, ct);

    private async Task<T> InStoreAsync<T>(string storeId, Func<NpgsqlConnection, NpgsqlTransaction, Task<T>> read, CancellationToken ct)
    {
        await using var connection = await _reader.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(ct).ConfigureAwait(false);
        await StoreScope.EnterAsync(tx, storeId, ct).ConfigureAwait(false);
        var result = await read(connection, tx).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return result;
    }
}
