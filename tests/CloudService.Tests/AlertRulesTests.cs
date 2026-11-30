using CloudService.Alerts;
using CloudService.Ingest;
using CloudService.Storage;
using EdgeAgent.Sending;
using EdgeAgent.Storage;

namespace CloudService.Tests;

/// <summary>
/// The two rules of ADR 014 on a real PostgreSQL. Cooler readings sit before the first export is due
/// (07:30), so each test is about one rule. Events go in as the edge sends them, through the
/// real store, so the rules read exactly what production stores.
/// </summary>
public sealed class AlertRulesTests(PostgresFixture postgres)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static readonly DateTimeOffset Day = new(2026, 11, 23, 0, 0, 0, TimeSpan.Zero);
    private static readonly RuleOptions TenMinutes = new() { CoolerMinutes = 10 };
    private long _offset;

    private static DateTimeOffset At(int hour, int minute) => Day.AddHours(hour).AddMinutes(minute);

    private KafkaMessage Message(string store, string type, string connector, string source, string payload)
    {
        var offset = _offset++;
        return Messages.Raw(store, OutboxSender.Envelope(
            new OutboxEvent(offset + 1, $"{type}-{offset}", connector, type, source, payload, Messages.StoredAt), store), offset);
    }

    private KafkaMessage Reading(string store, string cooler, DateTimeOffset at, string value) => Message(store, "SensorReading", "Cooler",
        $"cooler_{store}_{cooler}.csv",
        $$"""{"IdempotencyKey":"k","StoreId":"{{store}}","AssetId":"{{cooler}}","Metric":"air_temperature_c","Value":{{value}},"OccurredAtUtc":"{{at:O}}","SourceFile":"c.csv","SourceRow":1}""");

    /// <summary>One reading a minute from <paramref name="from"/>; each value given as JSON.</summary>
    private IEnumerable<KafkaMessage> Readings(string store, string cooler, DateTimeOffset from, params string[] values) =>
        values.Select((v, i) => Reading(store, cooler, from.AddMinutes(i), v));

    private static string[] Repeat(string value, int times) => [.. Enumerable.Repeat(value, times)];

    private KafkaMessage Received(string store, DateTimeOffset slot, int lines = 12)
    {
        var file = $"pos_{store}_{slot:yyyyMMdd_HHmm}.csv";
        return Message(store, Outbox.FileReceivedType, "POS", file,
            $$"""{"StoreId":"{{store}}","Source":"{{file}}","Outcome":"Processed","Lines":{{lines}},"Quarantined":0,"SizeBytes":900,"LastWriteUtc":"{{slot:O}}"}""");
    }

    private KafkaMessage Sale(string store, DateTimeOffset at) => Message(store, "PosLine", "POS", "pos.csv",
        $$"""{"IdempotencyKey":"k","StoreId":"{{store}}","Invoice":"1","Sku":"4087","Description":"TOMATOES","Quantity":1,"UnitPrice":3.27,"OccurredAtUtc":"{{at:O}}","CustomerId":null,"Country":"United Kingdom","SourceFile":"pos.csv","SourceRow":1,"IsCancellation":false}""");

    /// <summary>The day's 30 exports, 07:30 to 22:00, except those given.</summary>
    private IEnumerable<KafkaMessage> ExportsExcept(string store, params DateTimeOffset[] missing)
    {
        for (var slot = At(7, 30); slot <= At(22, 0); slot = slot.AddMinutes(30))
        {
            if (!missing.Contains(slot)) yield return Received(store, slot);
        }
    }

    private static async Task<IReadOnlyList<Alert>> Find(TestDatabase db, RuleOptions options, IEnumerable<KafkaMessage> events)
    {
        var outcome = await new EventStore(db.Ingest).StoreAsync([.. events], Ct);
        Assert.Equal(0, outcome.Rejected); // every test event is one the cloud accepts
        return await new AlertRules(db.Ingest, options).FindAsync(null, Ct);
    }

    [Fact]
    public async Task A_cooler_warm_for_N_minutes_raises_one_alert_at_the_Nth_minute_and_its_neighbour_none()
    {
        await using var db = await postgres.DatabaseAsync();

        var alerts = await Find(db, TenMinutes, [
            .. Readings("STORE-001", "COOLER-01", At(5, 0), [.. Repeat("3.1", 5), .. Repeat("6.4", 16), .. Repeat("3.0", 5)]),
            .. Readings("STORE-001", "COOLER-02", At(5, 0), Repeat("3.2", 26))]);

        var alert = Assert.Single(alerts);
        Assert.Equal(("STORE-001", AlertRules.CoolerWarm, "COOLER-01", At(5, 5), At(5, 15), "critical"),
            (alert.StoreId, alert.Rule, alert.AssetId, alert.EvidenceFrom, alert.RaisedAt, alert.Severity));
    }

    /// <summary>The edges: N minutes exactly is enough, one minute less is not; 5.00 is warm, 4.99 is not.</summary>
    [Theory]
    [InlineData("5.00", 11, true)]   // 05:05 to 05:15: ten minutes
    [InlineData("5.00", 10, false)]  // 05:05 to 05:14: nine
    [InlineData("4.99", 30, false)]
    public async Task How_long_and_how_warm_is_enough(string value, int readings, bool alerts)
    {
        await using var db = await postgres.DatabaseAsync();

        var found = await Find(db, TenMinutes,
            Readings("STORE-001", "COOLER-01", At(5, 0), [.. Repeat("3.1", 5), .. Repeat(value, readings), "3.0"]));

        Assert.Equal(alerts, found.Count == 1);
    }

    [Fact]
    public async Task One_cold_reading_starts_the_count_again()
    {
        await using var db = await postgres.DatabaseAsync();

        var alert = Assert.Single(await Find(db, TenMinutes,
            Readings("STORE-001", "COOLER-01", At(5, 0), [.. Repeat("7.0", 9), "4.2", .. Repeat("7.0", 12)])));

        Assert.Equal((At(5, 10), At(5, 20)), (alert.EvidenceFrom, alert.RaisedAt));
    }

    [Fact]
    public async Task Each_store_is_judged_on_its_own_readings()
    {
        await using var db = await postgres.DatabaseAsync();

        var alerts = await Find(db, TenMinutes, [
            .. Readings("STORE-001", "COOLER-01", At(5, 0), Repeat("8.0", 15)),
            .. Readings("STORE-002", "COOLER-01", At(5, 0), Repeat("3.0", 15))]);

        Assert.Equal("STORE-001", Assert.Single(alerts).StoreId);
    }

    /// <summary>Every external input is untrusted: a value that is not a number is left out, and the rule still runs.</summary>
    [Fact]
    public async Task A_reading_that_is_not_a_number_is_left_out_and_the_rule_still_runs()
    {
        await using var db = await postgres.DatabaseAsync();

        var alert = Assert.Single(await Find(db, TenMinutes,
            Readings("STORE-001", "COOLER-01", At(5, 0), [.. Repeat("6.0", 5), "\"hot\"", "null", .. Repeat("6.0", 6)])));

        Assert.Equal((At(5, 0), At(5, 10)), (alert.EvidenceFrom, alert.RaisedAt)); // the two odd readings are skipped, not cold
    }

    [Fact]
    public async Task A_slot_with_no_file_raises_one_alert_at_its_time_plus_the_grace()
    {
        await using var db = await postgres.DatabaseAsync();

        var alert = Assert.Single(await Find(db, TenMinutes,
            [.. ExportsExcept("STORE-001", At(19, 0)), Reading("STORE-001", "COOLER-01", At(23, 59), "3.0")]));

        Assert.Equal(("STORE-001", AlertRules.MissingExport, "pos-export", At(19, 0), At(19, 15), "warning"),
            (alert.StoreId, alert.Rule, alert.AssetId, alert.EvidenceFrom, alert.RaisedAt, alert.Severity));
        Assert.Contains("pos_STORE-001_20261123_1900.csv", alert.Detail, StringComparison.Ordinal);
    }

    /// <summary>A half hour nobody bought anything: the export still came, so nothing is missing.</summary>
    [Fact]
    public async Task An_export_with_no_rows_counts_as_received()
    {
        await using var db = await postgres.DatabaseAsync();

        var alerts = await Find(db, TenMinutes,
            [.. ExportsExcept("STORE-001", At(19, 0)), Received("STORE-001", At(19, 0), lines: 0), Reading("STORE-001", "COOLER-01", At(23, 59), "3.0")]);

        Assert.Empty(alerts);
    }

    [Theory]
    [InlineData(14, false)] // the store's clock at 19:14: the file may still come
    [InlineData(15, true)]
    public async Task A_file_is_missing_only_once_the_stores_clock_passes_its_grace(int minute, bool missing)
    {
        await using var db = await postgres.DatabaseAsync();

        var alerts = await Find(db, TenMinutes,
            [.. ExportsExcept("STORE-001", At(19, 0)), Reading("STORE-001", "COOLER-01", At(19, minute), "3.0")]);

        Assert.Equal(missing, alerts.Any(a => a.EvidenceFrom == At(19, 0)));
        Assert.DoesNotContain(alerts, a => a.EvidenceFrom > At(19, 0)); // later slots are not due yet
    }

    /// <summary>A till with a wrong date: one sale stamped 2099 cannot move the clock, one stamped 1999 adds no day.</summary>
    [Fact]
    public async Task A_sale_stamped_far_in_the_past_or_future_changes_nothing()
    {
        await using var db = await postgres.DatabaseAsync();

        var alerts = await Find(db, TenMinutes, [
            .. ExportsExcept("STORE-001", At(19, 0)), Reading("STORE-001", "COOLER-01", At(23, 59), "3.0"),
            Sale("STORE-001", new DateTimeOffset(2099, 1, 1, 12, 0, 0, TimeSpan.Zero)),
            Sale("STORE-001", new DateTimeOffset(1999, 1, 1, 12, 0, 0, TimeSpan.Zero))]);

        Assert.Equal(At(19, 0), Assert.Single(alerts).EvidenceFrom);
    }

    [Fact]
    public async Task Raising_again_stores_nothing_new_and_the_reader_sees_only_its_store()
    {
        await using var db = await postgres.DatabaseAsync();
        await new EventStore(db.Ingest).StoreAsync([
            .. Readings("STORE-001", "COOLER-01", At(5, 0), Repeat("8.0", 15)),
            .. Readings("STORE-002", "COOLER-01", At(5, 0), Repeat("8.0", 15))], Ct);
        var rules = new AlertRules(db.Ingest, TenMinutes);

        Assert.Equal(2, await rules.RaiseAsync(null, Ct));
        Assert.Equal(0, await rules.RaiseAsync(null, Ct));
        Assert.Equal(0, await rules.RaiseAsync(["STORE-001"], Ct));

        await using var connection = await db.Reader.OpenConnectionAsync(Ct);
        await using var tx = await connection.BeginTransactionAsync(Ct);
        await StoreScope.EnterAsync(tx, "STORE-002", Ct);
        await using var read = new Npgsql.NpgsqlCommand("SELECT string_agg(store_id, ',') FROM alerts", connection, tx);
        Assert.Equal("STORE-002", await read.ExecuteScalarAsync(Ct));
    }
}
