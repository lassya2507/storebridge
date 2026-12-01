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

/// <summary>What became of one feed's files: by outcome, how many files and how many reads (a growing log is read again).</summary>
public sealed record FileOutcomes(string Outcome, int Files, int Reads);

/// <summary>One feed (the till, the coolers, scheduling): what reached the cloud, and when it last did.</summary>
/// <param name="LastDelaySeconds">From the agent storing the latest event to the cloud storing it.</param>
public sealed record FeedHealth(string Connector, int Records, IReadOnlyList<FileOutcomes> Files, DateTimeOffset LastReceivedAt, double LastDelaySeconds);

/// <summary>Rows set aside for one reason: how many, and the latest file and row (never the row's content).</summary>
public sealed record QuarantineReason(string Reason, int Rows, string LastSource, int? LastRow);

/// <summary>Messages the cloud refused for one reason (ADR 013).</summary>
public sealed record RejectedReason(string Reason, int Messages);

/// <summary>
/// The agent's latest word on what waits at the store (ADR 018): when the cloud heard it, and what it said.
/// </summary>
/// <param name="EverySeconds">How often the agent says it: a page can tell an agent gone quiet from one with nothing new.</param>
/// <param name="TimeZone">The time zone the agent reads the till's times in; null from an agent that does not say.</param>
/// <param name="SameTimeZone">Whether it keeps the same clock as the dashboard's <c>StoreTimeZone</c>, which sets the
/// sales panel's days and half hours; null when the agent does not say.</param>
public sealed record AgentHealth(
    DateTimeOffset LastHeardAt, long Pending, long Dead, string? OldestStoredAt, int EverySeconds, string? TimeZone, bool? SameTimeZone);

/// <summary>The data-health panel: everything over the last <see cref="StoreReader.HealthHours"/> hours of the cloud's clock.</summary>
/// <param name="StoreTimeZone">The dashboard's own setting, to show beside the agent's when they differ.</param>
public sealed record HealthView(
    DateTimeOffset Now, IReadOnlyList<FeedHealth> Feeds, int QuarantinedRows, int Resolved, IReadOnlyList<QuarantineReason> Reasons,
    IReadOnlyList<RejectedReason> Rejected, int DeadLettered, AgentHealth? Agent, string StoreTimeZone);

/// <summary>Half an hour of one store's tills, by when each sale happened.</summary>
/// <param name="Sales">Quantity times unit price over the lines of receipts that are not cancellations (a returned line counts against its receipt).</param>
/// <param name="Cancelled">What cancellations (invoices that start with C) reversed, as a positive amount.</param>
/// <param name="Receipts">Receipts that are not cancellations.</param>
public sealed record SalesBucket(DateTimeOffset At, decimal Sales, decimal Cancelled, int Receipts);

/// <summary>
/// The store's sales on its latest trading day (<see cref="TradingHours"/>), in
/// <see cref="StoreReader.SalesBucketMinutes"/>-minute buckets of its own clock. A half hour with no
/// sales has no bucket. All null and empty until the store has a sale.
/// </summary>
/// <param name="Opens">When the store opened that day; with <paramref name="Closes"/>, the hours in which a half hour with no sales is named.</param>
/// <param name="From">The chart's start: the opening, or an earlier half hour that sold.</param>
/// <param name="To">The chart's end: the closing, or the end of a later half hour that sold.</param>
public sealed record SalesView(
    string Currency, int BucketMinutes, DateOnly? Day, DateTimeOffset? Opens, DateTimeOffset? Closes,
    DateTimeOffset? From, DateTimeOffset? To, DateTimeOffset? LatestSaleAt, IReadOnlyList<SalesBucket> Buckets);

/// <summary>
/// Reads one store's rows for the dashboard, logged in as <c>storebridge_reader</c>. Every read is
/// one transaction scoped to one store (<see cref="StoreScope"/>), so PostgreSQL itself returns only
/// that store's rows: the queries have no <c>WHERE store_id</c> of their own (ADR 016, decision 2).
/// </summary>
public sealed class StoreReader(NpgsqlDataSource reader, decimal coolerLimitC, string currency, TradingHours hours)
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

    /// <summary>The data-health panel's window, on the cloud's clock: what reached the cloud recently.</summary>
    public const int HealthHours = 24;

    /// <summary>The most quarantine reasons listed, the most common first; a reason is cut to 200 characters.</summary>
    public const int ReasonLimit = 10;

    /// <summary>
    /// What reached the cloud for this store over the last <see cref="HealthHours"/> hours: per feed,
    /// its records, its files by outcome, and when it was last heard; the rows set aside, by reason;
    /// the messages the cloud refused; the agent's dead letters. Counts and names only, never a row's content.
    /// </summary>
    public Task<HealthView> HealthAsync(string storeId, CancellationToken ct) => InStoreAsync(storeId, async (connection, tx) =>
    {
        // $1 is the window in hours; $2, where a query has one, the most rows it returns.
        async Task<List<T>> Rows<T>(string sql, Func<NpgsqlDataReader, T> read, bool windowed = true, bool limited = false)
        {
            await using var command = new NpgsqlCommand(sql, connection, tx);
            if (windowed)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = HealthHours });
            }
            if (limited)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = ReasonLimit });
            }
            await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            var list = new List<T>();
            while (await row.ReadAsync(ct).ConfigureAwait(false))
            {
                list.Add(read(row));
            }
            return list;
        }

        const string Recent = "received_at > now() - make_interval(hours => $1)";
        var now = (await Rows("SELECT now()", r => r.GetFieldValue<DateTimeOffset>(0), windowed: false))[0];
        var files = await Rows($"""
            SELECT connector, coalesce(data->>'Outcome', '?'), count(DISTINCT source)::int, count(*)::int
            FROM events WHERE type = 'FileReceived' AND {Recent}
            GROUP BY 1, 2 ORDER BY 1, 2
            """, r => (Connector: r.GetString(0), Outcome: new FileOutcomes(r.GetString(1), r.GetInt32(2), r.GetInt32(3))));
        var feeds = await Rows($"""
            SELECT connector,
                   count(*) FILTER (WHERE type NOT IN ('FileReceived', 'Quarantined', 'Resolved', 'DeadLettered'))::int,
                   max(received_at),
                   extract(epoch FROM (array_agg(received_at - stored_at ORDER BY received_at DESC, key))[1])::float8
            FROM events WHERE {Recent} AND type <> 'AgentStatus'
            GROUP BY connector ORDER BY connector
            """, r => new FeedHealth(r.GetString(0), r.GetInt32(1),
                files.Where(f => f.Connector == r.GetString(0)).Select(f => f.Outcome).ToList(),
                r.GetFieldValue<DateTimeOffset>(2), r.GetDouble(3)));
        var reasons = await Rows($"""
            SELECT left(coalesce(data->>'Reason', '?'), 200) AS reason, count(*)::int,
                   (array_agg(source ORDER BY received_at DESC, key))[1],
                   (array_agg(CASE WHEN jsonb_typeof(data->'Row') = 'number' THEN (data->>'Row')::int END ORDER BY received_at DESC, key))[1]
            FROM events WHERE type = 'Quarantined' AND coalesce(data->>'Part', '1') = '1' AND {Recent}
            GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT $2
            """, r => new QuarantineReason(r.GetString(0), r.GetInt32(1), r.GetString(2), r.IsDBNull(3) ? null : r.GetInt32(3)), limited: true);
        var counts = (await Rows($"""
            SELECT count(*) FILTER (WHERE type = 'Quarantined' AND coalesce(data->>'Part', '1') = '1')::int,
                   count(*) FILTER (WHERE type = 'Resolved')::int,
                   count(*) FILTER (WHERE type = 'DeadLettered')::int
            FROM events WHERE {Recent}
            """, r => (Quarantined: r.GetInt32(0), Resolved: r.GetInt32(1), Dead: r.GetInt32(2))))[0];
        var rejected = await Rows($"""
            SELECT left(reason, 200), count(*)::int FROM rejected WHERE {Recent} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT $2
            """, r => new RejectedReason(r.GetString(0), r.GetInt32(1)), limited: true);
        // The agent's latest status: the newest the cloud received. Numbers that are not numbers read as unknown.
        var agent = (await Rows($"""
            SELECT received_at,
                   CASE WHEN jsonb_typeof(data->'Pending') = 'number' THEN (data->>'Pending')::bigint END,
                   CASE WHEN jsonb_typeof(data->'Dead') = 'number' THEN (data->>'Dead')::bigint END,
                   CASE WHEN jsonb_typeof(data->'OldestStoredAt') = 'string' THEN data->>'OldestStoredAt' END,
                   CASE WHEN jsonb_typeof(data->'EverySeconds') = 'number' THEN (data->>'EverySeconds')::int END,
                   CASE WHEN jsonb_typeof(data->'TimeZone') = 'string' THEN left(data->>'TimeZone', 100) END
            FROM events WHERE type = 'AgentStatus' AND {Recent}
            ORDER BY received_at DESC, key DESC LIMIT 1
            """, r => r.IsDBNull(1) || r.IsDBNull(2) || r.IsDBNull(4) ? null
                : new AgentHealth(r.GetFieldValue<DateTimeOffset>(0), r.GetInt64(1), r.GetInt64(2), r.IsDBNull(3) ? null : r.GetString(3), r.GetInt32(4),
                    r.IsDBNull(5) ? null : r.GetString(5), r.IsDBNull(5) ? null : SameClock(r.GetString(5)))))
            .FirstOrDefault();
        return new HealthView(now, feeds, counts.Quarantined, counts.Resolved, reasons, rejected, counts.Dead, agent, hours.Zone.Id);
    }, ct);

    /// <summary>Minutes per bar: the till exports' own cadence, so a missing export is one empty bar.</summary>
    public const int SalesBucketMinutes = 30;

    // A till line as the panel counts it: quantity times price, both numbers; a cancellation's lines apart.
    private const string Sales = """
        WITH lines AS (
            SELECT occurred_at AS at, data->>'Invoice' AS invoice,
                   CASE WHEN jsonb_typeof(data->'Quantity') = 'number' AND jsonb_typeof(data->'UnitPrice') = 'number'
                        THEN (data->'Quantity')::numeric * (data->'UnitPrice')::numeric END AS amount
            FROM events
            WHERE type = 'PosLine' AND occurred_at IS NOT NULL AND jsonb_typeof(data->'Invoice') = 'string'
        ),
        sales AS (SELECT at, invoice, amount, starts_with(invoice, 'C') AS cancellation FROM lines WHERE amount IS NOT NULL)
        """;

    /// <summary>
    /// The store's sales per half hour on its latest trading day (the day of its latest sale, by its own
    /// clock), by event time, so sales that arrive late after an outage fill their own half hour
    /// instead of piling onto the one they arrived in. The half hours are the store's. Only lines the
    /// agent accepted are events; rows it set aside never count. A line whose quantity or price is not
    /// a number is left out.
    /// </summary>
    public Task<SalesView> SalesAsync(string storeId, CancellationToken ct) => InStoreAsync(storeId, async (connection, tx) =>
    {
        await using (var last = new NpgsqlCommand($"{Sales} SELECT max(at) FROM sales", connection, tx))
        {
            if (await last.ExecuteScalarAsync(ct).ConfigureAwait(false) is not DateTime latestUtc)
            {
                return new SalesView(currency, SalesBucketMinutes, null, null, null, null, null, null, []);
            }
            var latest = new DateTimeOffset(DateTime.SpecifyKind(latestUtc, DateTimeKind.Utc));
            var day = hours.DayOf(latest);
            var (start, end) = (hours.At(day, TimeSpan.Zero), hours.At(day.AddDays(1), TimeSpan.Zero));
            var (opens, closes) = (hours.At(day, hours.Opens), hours.At(day, hours.Closes));

            await using var command = new NpgsqlCommand($"""
                {Sales}
                SELECT date_bin(make_interval(mins => $3), at, $1) AS bucket,
                       coalesce(sum(amount) FILTER (WHERE NOT cancellation), 0),
                       coalesce(-sum(amount) FILTER (WHERE cancellation), 0),
                       count(DISTINCT invoice) FILTER (WHERE NOT cancellation)::int
                FROM sales
                WHERE at >= $1 AND at < $2
                GROUP BY bucket
                ORDER BY bucket
                """, connection, tx);
            command.Parameters.Add(new NpgsqlParameter { Value = start }); // the store's midnight: its half hours, whatever its offset
            command.Parameters.Add(new NpgsqlParameter { Value = end });
            command.Parameters.Add(new NpgsqlParameter { Value = SalesBucketMinutes });
            await using var row = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            var buckets = new List<SalesBucket>();
            while (await row.ReadAsync(ct).ConfigureAwait(false))
            {
                buckets.Add(new SalesBucket(row.GetFieldValue<DateTimeOffset>(0), row.GetDecimal(1), row.GetDecimal(2), row.GetInt32(3)));
            }
            // The chart spans the opening hours, and any half hour sold in outside them.
            var from = buckets[0].At < opens ? buckets[0].At : opens;
            var to = buckets[^1].At.AddMinutes(SalesBucketMinutes) > closes ? buckets[^1].At.AddMinutes(SalesBucketMinutes) : closes;
            return new SalesView(currency, SalesBucketMinutes, day, opens, closes, from, to, latest, buckets);
        }
    }, ct);

    /// <summary>
    /// Whether a time zone the agent names keeps the same clock as the dashboard's. The name comes from
    /// the store; one this machine does not know is not the same. .NET's lookup refuses a name that is
    /// a path (a test sends <c>../../../etc/passwd</c>), and the query cuts the name to 100 characters.
    /// </summary>
    private bool SameClock(string zone) =>
        TimeZoneInfo.TryFindSystemTimeZoneById(zone, out var theirs)
        && (theirs.Id == hours.Zone.Id || theirs.HasSameRules(hours.Zone));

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
