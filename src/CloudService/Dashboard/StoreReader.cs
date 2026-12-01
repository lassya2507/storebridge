using System.Text.Json;
using CloudService.Storage;
using Npgsql;

namespace CloudService.Dashboard;

/// <summary>One alert as the dashboard shows it. Its key is (Rule, AssetId, EvidenceFrom): the page merges by it.</summary>
/// <param name="RaisedAt">Event time: the reading, or the store's clock, that raised it (ADR 014).</param>
/// <param name="CreatedAt">Wall clock: when the cloud stored it.</param>
public sealed record AlertView(
    string Rule, string AssetId, DateTimeOffset EvidenceFrom, DateTimeOffset RaisedAt, string Severity, JsonElement Detail, DateTimeOffset CreatedAt);

/// <summary>Five minutes of one cooler: its lowest and highest air temperature, and whether a defrost was reported.</summary>
/// <param name="MinC">Null when the five minutes had no temperature reading, only defrost states.</param>
public sealed record CoolerBucket(DateTimeOffset At, decimal? MinC, decimal? MaxC, bool Defrosting);

public sealed record CoolerView(string AssetId, IReadOnlyList<CoolerBucket> Buckets);

/// <summary>
/// The store's coolers over the <see cref="StoreReader.CoolerHours"/> hours up to its latest reading
/// (the store's clock, as the rules use: ADR 014), against the limit the cooler rule uses.
/// </summary>
public sealed record CoolersView(decimal LimitC, DateTimeOffset? From, DateTimeOffset? To, IReadOnlyList<CoolerView> Coolers);

/// <summary>
/// Reads one store's rows for the dashboard, logged in as <c>storebridge_reader</c>. Every read is
/// one transaction scoped to one store (<see cref="StoreScope"/>), so PostgreSQL itself returns only
/// that store's rows: the queries have no <c>WHERE store_id</c> of their own (ADR 016, decision 2).
/// </summary>
public sealed class StoreReader(NpgsqlDataSource reader, decimal coolerLimitC = 5.0m)
{
    /// <summary>How far back the cooler chart reaches from the store's latest reading.</summary>
    public const int CoolerHours = 24;

    /// <summary>
    /// Minutes per point on the chart: 288 a day instead of 1,440 readings. Each keeps its highest and
    /// lowest temperature, so a warm spike is never averaged away.
    /// </summary>
    public const int BucketMinutes = 5;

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

    /// <summary>
    /// Each cooler's readings in <see cref="BucketMinutes"/>-minute buckets over the last
    /// <see cref="CoolerHours"/> hours of the store's clock. A value that is not a number is left out,
    /// as the rule leaves it out; a defrost counts when the controller reported 1 in the bucket.
    /// </summary>
    public Task<CoolersView> CoolersAsync(string storeId, CancellationToken ct) => InStoreAsync(storeId, async (connection, tx) =>
    {
        await using var command = new NpgsqlCommand("""
            WITH readings AS (
                SELECT data->>'AssetId' AS asset_id, occurred_at AS at, data->>'Metric' AS metric,
                       CASE WHEN jsonb_typeof(data->'Value') = 'number' THEN (data->'Value')::numeric END AS value
                FROM events
                WHERE type = 'SensorReading' AND occurred_at IS NOT NULL AND data->>'AssetId' IS NOT NULL
                  AND data->>'Metric' IN ('air_temperature_c', 'defrost_active')
            ),
            clock AS (SELECT max(at) AS latest FROM readings)
            SELECT r.asset_id, date_bin(make_interval(mins => $2), r.at, timestamptz '2000-01-01') AS bucket,
                   min(r.value) FILTER (WHERE r.metric = 'air_temperature_c'),
                   max(r.value) FILTER (WHERE r.metric = 'air_temperature_c'),
                   coalesce(bool_or(r.value = 1) FILTER (WHERE r.metric = 'defrost_active'), false),
                   c.latest
            FROM readings r, clock c
            WHERE r.at > c.latest - make_interval(hours => $1)
            GROUP BY r.asset_id, bucket, c.latest
            ORDER BY r.asset_id, bucket
            """, connection, tx);
        command.Parameters.Add(new NpgsqlParameter { Value = CoolerHours });
        command.Parameters.Add(new NpgsqlParameter { Value = BucketMinutes });
        await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var coolers = new List<CoolerView>();
        List<CoolerBucket> buckets = [];
        DateTimeOffset? latest = null;
        while (await row.ReadAsync(ct).ConfigureAwait(false))
        {
            var asset = row.GetString(0);
            if (coolers.Count == 0 || coolers[^1].AssetId != asset)
            {
                buckets = [];
                coolers.Add(new CoolerView(asset, buckets)); // rows come ordered by cooler, then time
            }
            buckets.Add(new CoolerBucket(row.GetFieldValue<DateTimeOffset>(1),
                row.IsDBNull(2) ? null : row.GetDecimal(2), row.IsDBNull(3) ? null : row.GetDecimal(3), row.GetBoolean(4)));
            latest = row.GetFieldValue<DateTimeOffset>(5);
        }
        return new CoolersView(coolerLimitC, latest?.AddHours(-CoolerHours), latest, coolers);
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
