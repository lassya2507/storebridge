using System.ComponentModel.DataAnnotations;
using CloudService.Storage;
using Npgsql;
using NpgsqlTypes;

namespace CloudService.Alerts;

/// <summary>The rules' settings (ADR 014). <see cref="CoolerMinutes"/> is the N chosen on the tuning seeds.</summary>
public sealed class RuleOptions
{
    public const string SectionName = "CloudService:Rules";

    /// <summary>The cold-holding limit, FDA Food Code 3-501.16: 41 °F.</summary>
    [Range(-50.0, 50.0)]
    public decimal CoolerLimitC { get; set; } = 5.0m;

    /// <summary>How long every reading must stay at or above the limit. No default: chosen by tuning.</summary>
    [Range(1, 24 * 60)]
    public int CoolerMinutes { get; set; }

    /// <summary>
    /// The longest a defrost the controller reports is left out of that count (ADR 015): Heatcraft's
    /// air-defrost default. Past it the heater is stuck or the controller is wrong, and time counts.
    /// A site sets its controller's own maximum.
    /// </summary>
    [Range(1, 180)]
    public int DefrostMaxMinutes { get; set; } = 40;

    /// <summary>The till's export schedule, in UTC: the first and last file of the day and the gap between.</summary>
    public TimeSpan ExportFirstSlot { get; set; } = new(7, 30, 0);

    public TimeSpan ExportLastSlot { get; set; } = new(22, 0, 0);

    [Range(1, 24 * 60)]
    public int ExportEveryMinutes { get; set; } = 30;

    /// <summary>How late a file may be before it counts as missing.</summary>
    [Range(0, 24 * 60)]
    public int ExportGraceMinutes { get; set; } = 15;
}

/// <summary>One alert as a rule raises it. Times are event times (ADR 014, decision 2).</summary>
/// <param name="Trace">The trace of the event that raised it, as stored with that event (ADR 020); null if it had none.</param>
public sealed record Alert(
    string StoreId, string Rule, string AssetId, DateTimeOffset EvidenceFrom, DateTimeOffset RaisedAt, string Severity, string Detail,
    string? Trace = null);

public interface IAlertRules
{
    /// <summary>Stores what the rules find for these stores (every store when null). Returns the alerts that are new.</summary>
    Task<IReadOnlyList<Alert>> RaiseAsync(IReadOnlyCollection<string>? stores, CancellationToken ct);
}

/// <summary>
/// The alert rules (ADRs 014 and 015), as SQL over the stored events. Each SELECT returns alerts
/// keyed as the table is, so storing them again changes nothing; the evaluation runs the same SELECTs.
/// Each also returns the trace of the event that raised the alert, kept with it (ADR 020).
/// </summary>
public sealed class AlertRules(NpgsqlDataSource db, RuleOptions options) : IAlertRules
{
    public const string CoolerWarm = "cooler_warm";
    public const string MissingExport = "missing_export";
    public const string FileNotRead = "file_not_read";
    public const string RowsQuarantined = "rows_quarantined";

    private const string Columns = "store_id, rule, asset_id, evidence_from, raised_at, severity, detail, trace";

    /// <summary>
    /// Rule A: every reading at or above the limit for N minutes, not counting the time the cooler's
    /// controller reported a defrost (ADR 015). A streak is numbered by how many readings below the
    /// limit came before it, so a single cold reading starts a new one; a defrost neither ends one nor
    /// adds to it. It fires at the first warm reading whose streak time, less its defrost time so far,
    /// reaches N. A value that is not a number is neither warm nor cold (the CASE, so the cast never
    /// sees it and cannot stop the rule for every store); a reading without a cooler matches no streak.
    /// <para>
    /// A defrost runs from a <c>defrost_active</c> of 1 to the next 0, read only where the state
    /// changes (a controller reporting every minute reads the same), and counts for at most
    /// <see cref="RuleOptions.DefrostMaxMinutes"/>: a defrost that never ends is a fault. Values
    /// other than 0 and 1 are ignored. A cooler with no defrost rows is judged as before.
    /// </para>
    /// </summary>
    private const string CoolerSql = """
        WITH readings AS (
            SELECT store_id, data->>'AssetId' AS asset_id, occurred_at AS at, trace,
                   (CASE WHEN jsonb_typeof(data->'Value') = 'number' THEN (data->'Value')::numeric END) >= $2 AS warm
            FROM events
            WHERE type = 'SensorReading' AND data->>'Metric' = 'air_temperature_c' AND occurred_at IS NOT NULL
              AND ($1::text[] IS NULL OR store_id = ANY($1))
        ),
        streaks AS (
            SELECT *, count(*) FILTER (WHERE NOT warm)
                          OVER (PARTITION BY store_id, asset_id ORDER BY at ROWS UNBOUNDED PRECEDING) AS streak
            FROM readings
        ),
        starts AS (
            SELECT store_id, asset_id, streak, min(at) AS evidence_from
            FROM streaks WHERE warm GROUP BY store_id, asset_id, streak
        ),
        states AS (
            SELECT store_id, data->>'AssetId' AS asset_id, occurred_at AS at,
                   CASE WHEN jsonb_typeof(data->'Value') = 'number' THEN (data->'Value')::numeric END AS state
            FROM events
            WHERE type = 'SensorReading' AND data->>'Metric' = 'defrost_active' AND occurred_at IS NOT NULL
              AND ($1::text[] IS NULL OR store_id = ANY($1))
        ),
        changes AS (
            SELECT store_id, asset_id, at, state = 1 AS defrosting
            FROM (SELECT *, lag(state) OVER (PARTITION BY store_id, asset_id ORDER BY at) AS before
                  FROM states WHERE state IN (0, 1)) s
            WHERE before IS DISTINCT FROM state
        ),
        defrosts AS (
            SELECT store_id, asset_id, started, least(ended, started + make_interval(mins => $4::int)) AS ended
            FROM (SELECT store_id, asset_id, defrosting, at AS started,
                         lead(at) OVER (PARTITION BY store_id, asset_id ORDER BY at) AS ended
                  FROM changes) c
            WHERE defrosting
        )
        SELECT r.store_id, 'cooler_warm', r.asset_id, s.evidence_from, min(r.at), 'critical',
               jsonb_build_object('limit_c', $2::numeric, 'minutes', $3::int, 'defrost_max_minutes', $4::int),
               (array_agg(r.trace ORDER BY r.at))[1]
        FROM streaks r JOIN starts s USING (store_id, asset_id, streak)
        WHERE r.warm AND r.at - s.evidence_from - coalesce((
                  SELECT sum(least(d.ended, r.at) - greatest(d.started, s.evidence_from))
                  FROM defrosts d
                  WHERE d.store_id = r.store_id AND d.asset_id = r.asset_id AND d.started < r.at AND d.ended > s.evidence_from
              ), interval '0') >= make_interval(mins => $3::int)
        GROUP BY r.store_id, r.asset_id, s.evidence_from
        """;

    /// <summary>
    /// Rule B: a slot is missing once the store's clock has passed it plus the grace and no file of
    /// its name was received, rows or not. The clock is the store's latest event time, leaving out
    /// events dated more than an hour after the cloud received them: one sale stamped 2099 by a till
    /// with a wrong date would otherwise move the clock past the real day and blind the rule. Only
    /// days with events, within a day of the clock, are checked: a closed store, or a sale stamped
    /// 1999, raises nothing.
    /// </summary>
    private const string ExportSql = """
        WITH clock AS (
            SELECT store_id, max(occurred_at) AS now
            FROM events
            WHERE occurred_at IS NOT NULL AND occurred_at <= received_at + interval '1 hour'
              AND ($1::text[] IS NULL OR store_id = ANY($1))
            GROUP BY store_id
        ),
        days AS (
            SELECT DISTINCT e.store_id, c.now, (e.occurred_at AT TIME ZONE 'UTC')::date AS day
            FROM events e JOIN clock c USING (store_id)
            WHERE e.occurred_at IS NOT NULL AND e.occurred_at BETWEEN c.now - interval '1 day' AND c.now
        ),
        slots AS (
            SELECT d.store_id, d.now, s.slot,
                   format('pos_%s_%s.csv', d.store_id, to_char(s.slot AT TIME ZONE 'UTC', 'YYYYMMDD_HH24MI')) AS file
            FROM days d, generate_series((d.day + $2::interval) AT TIME ZONE 'UTC', (d.day + $3::interval) AT TIME ZONE 'UTC',
                                         make_interval(mins => $4::int)) AS s(slot)
        )
        SELECT s.store_id, 'missing_export', 'pos-export', s.slot, s.slot + make_interval(mins => $5::int), 'warning',
               jsonb_build_object('file', s.file, 'grace_minutes', $5::int),
               (SELECT e.trace FROM events e
                WHERE e.store_id = s.store_id AND e.occurred_at >= s.slot + make_interval(mins => $5::int)
                  AND e.occurred_at <= e.received_at + interval '1 hour'
                ORDER BY e.occurred_at, e.key LIMIT 1)
        FROM slots s
        WHERE s.slot + make_interval(mins => $5::int) <= s.now
          AND NOT EXISTS (SELECT 1 FROM events e WHERE e.store_id = s.store_id AND e.type = 'FileReceived' AND e.source = s.file)
        """;

    /// <summary>
    /// Rule C: a file the edge agent received but stored none of: rejected whole (a mapped column
    /// missing, as when a till update renames one), too large, refused or empty. Rule B counts such
    /// a file as received, so without this rule its rows would be lost without a word. The alert's
    /// time is when the agent recorded the file; its asset is the file's name; its reason the agent's
    /// (cut to 200 characters), which names the missing column.
    /// </summary>
    private const string FileNotReadSql = """
        SELECT store_id, 'file_not_read', source, stored_at, stored_at, 'warning',
               jsonb_build_object('outcome', data->>'Outcome', 'connector', connector, 'reason', left(data->>'Detail', 200)), trace
        FROM events
        WHERE type = 'FileReceived' AND data->>'Outcome' IN ('Rejected', 'TooLarge', 'Refused', 'Empty')
          AND ($1::text[] IS NULL OR store_id = ANY($1))
        """;

    /// <summary>
    /// Rule D: a file read with rows set aside in quarantine (ADR 012), one alert per read with that
    /// read's own count, taken from its arrival event so a batch boundary never splits it.
    /// </summary>
    private const string RowsQuarantinedSql = """
        SELECT store_id, 'rows_quarantined', source, stored_at, stored_at, 'info',
               jsonb_build_object('quarantined', data->'Quarantined', 'lines', data->'Lines', 'connector', connector), trace
        FROM events
        WHERE type = 'FileReceived' AND data->>'Outcome' = 'Processed'
          AND (CASE WHEN jsonb_typeof(data->'Quarantined') = 'number' THEN (data->'Quarantined')::numeric END) > 0
          AND ($1::text[] IS NULL OR store_id = ANY($1))
        """;

    /// <summary>What the rules find now, stored or not: the evaluation reads this.</summary>
    public async Task<IReadOnlyList<Alert>> FindAsync(IReadOnlyCollection<string>? stores, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct).ConfigureAwait(false);
        var alerts = new List<Alert>();
        foreach (var (sql, bind) in Rules())
        {
            await using var command = new NpgsqlCommand(sql, connection);
            bind(command, stores);
            await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                alerts.Add(Read(reader));
            }
        }
        return alerts;
    }

    /// <summary>
    /// Stores the new alerts and, in the same transaction, sends one notice per store that got one
    /// (<see cref="Changes"/>): the dashboard hears of an alert only once it is committed.
    /// </summary>
    public async Task<IReadOnlyList<Alert>> RaiseAsync(IReadOnlyCollection<string>? stores, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(ct).ConfigureAwait(false);
        var raised = new List<Alert>();
        foreach (var (sql, bind) in Rules())
        {
            // RETURNING gives only the rows inserted now, not those already stored.
            await using var command = new NpgsqlCommand(
                $"INSERT INTO alerts ({Columns}) {sql} ON CONFLICT DO NOTHING RETURNING store_id, rule, asset_id, evidence_from, raised_at, severity, detail::text, trace",
                connection, tx);
            bind(command, stores);
            await using var inserted = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await inserted.ReadAsync(ct).ConfigureAwait(false))
            {
                raised.Add(Read(inserted));
            }
        }
        await Changes.NotifyAsync(tx, Changes.Alerts, raised.Select(a => a.StoreId).ToHashSet(StringComparer.Ordinal), ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return raised;
    }

    private static Alert Read(NpgsqlDataReader row) => new(row.GetString(0), row.GetString(1), row.GetString(2),
        row.GetFieldValue<DateTimeOffset>(3), row.GetFieldValue<DateTimeOffset>(4), row.GetString(5), row.GetString(6),
        row.IsDBNull(7) ? null : row.GetString(7));

    private IEnumerable<(string Sql, Action<NpgsqlCommand, IReadOnlyCollection<string>?> Bind)> Rules()
    {
        yield return (CoolerSql, (c, stores) =>
        {
            Stores(c, stores);
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Numeric, Value = options.CoolerLimitC });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = options.CoolerMinutes });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = options.DefrostMaxMinutes });
        });
        yield return (ExportSql, (c, stores) =>
        {
            Stores(c, stores);
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = options.ExportFirstSlot });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = options.ExportLastSlot });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = options.ExportEveryMinutes });
            c.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = options.ExportGraceMinutes });
        });
        yield return (FileNotReadSql, Stores);
        yield return (RowsQuarantinedSql, Stores);
    }

    private static void Stores(NpgsqlCommand command, IReadOnlyCollection<string>? stores) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = stores is null ? DBNull.Value : stores.ToArray(),
        });
}
