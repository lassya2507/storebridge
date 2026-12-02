using System.Text.Json;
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
    private static readonly RuleOptions TenMinutes = new() { CoolerMinutes = 10, DefrostMaxMinutes = 40 };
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

    /// <summary>The cooler controller's defrost state, as one more metric in the cooler feed (ADR 015).</summary>
    private KafkaMessage Defrost(string store, string cooler, DateTimeOffset at, string value) => Message(store, "SensorReading", "Cooler",
        $"cooler_{store}_{cooler}.csv",
        $$"""{"IdempotencyKey":"k","StoreId":"{{store}}","AssetId":"{{cooler}}","Metric":"defrost_active","Value":{{value}},"OccurredAtUtc":"{{at:O}}","SourceFile":"c.csv","SourceRow":1}""");

    private KafkaMessage Received(string store, DateTimeOffset slot, int lines = 12, string outcome = "Processed", int quarantined = 0, string? detail = null)
    {
        var file = $"pos_{store}_{slot:yyyyMMdd_HHmm}.csv";
        return Message(store, Outbox.FileReceivedType, "POS", file,
            $$"""{"StoreId":"{{store}}","Source":"{{file}}","Outcome":"{{outcome}}","Lines":{{lines}},"Quarantined":{{quarantined}},"SizeBytes":900,"LastWriteUtc":"{{slot:O}}","Detail":{{JsonSerializer.Serialize(detail)}}}""");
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

    // --- defrosts the controller reports (ADR 015) ---

    /// <summary>20 minutes of defrost inside a warm run: not counted, and it does not end the run. Its neighbour has no defrost rows.</summary>
    [Fact]
    public async Task A_reported_defrost_is_not_counted_and_does_not_end_the_warm_run()
    {
        await using var db = await postgres.DatabaseAsync();

        var alerts = await Find(db, TenMinutes, [
            .. Readings("STORE-001", "COOLER-01", At(5, 0), Repeat("6.4", 36)),
            Defrost("STORE-001", "COOLER-01", At(5, 6), "1"), Defrost("STORE-001", "COOLER-01", At(5, 26), "0"),
            .. Readings("STORE-001", "COOLER-02", At(5, 0), Repeat("6.4", 36))]);

        Assert.Equal([("COOLER-01", At(5, 0), At(5, 30)), ("COOLER-02", At(5, 0), At(5, 10))],
            alerts.OrderBy(a => a.AssetId).Select(a => (a.AssetId, a.EvidenceFrom, a.RaisedAt)));
    }

    /// <summary>ADR 014's held-out false alarm: a blip ran into a defrost. Warm 27 minutes, 20 of them defrosting.</summary>
    [Fact]
    public async Task A_short_warm_spell_around_a_defrost_raises_nothing()
    {
        await using var db = await postgres.DatabaseAsync();

        var alerts = await Find(db, TenMinutes, [
            .. Readings("STORE-001", "COOLER-01", At(5, 0), [.. Repeat("7.2", 28), .. Repeat("3.0", 5)]),
            Defrost("STORE-001", "COOLER-01", At(5, 4), "1"), Defrost("STORE-001", "COOLER-01", At(5, 24), "0")]);

        Assert.Empty(alerts);
    }

    /// <summary>A heater that stays on: the defrost counts for 40 minutes, then the time counts, reported once or every minute.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_defrost_that_never_ends_counts_again_after_its_longest(bool reportedEveryMinute)
    {
        await using var db = await postgres.DatabaseAsync();
        IEnumerable<KafkaMessage> states = reportedEveryMinute
            ? Enumerable.Range(0, 91).Select(m => Defrost("STORE-001", "COOLER-01", At(5, 0).AddMinutes(m), "1")).ToList()
            : [Defrost("STORE-001", "COOLER-01", At(5, 0), "1")];

        var alert = Assert.Single(await Find(db, TenMinutes,
            [.. Readings("STORE-001", "COOLER-01", At(5, 0), Repeat("9.5", 91)), .. states]));

        Assert.Equal((At(5, 0), At(5, 50)), (alert.EvidenceFrom, alert.RaisedAt));
    }

    /// <summary>Untrusted input: a 2 or a word is ignored; it neither starts a defrost nor ends one.</summary>
    [Fact]
    public async Task A_defrost_value_other_than_0_or_1_is_ignored()
    {
        await using var db = await postgres.DatabaseAsync();

        var alert = Assert.Single(await Find(db, TenMinutes, [
            .. Readings("STORE-001", "COOLER-01", At(5, 0), Repeat("6.0", 41)),
            Defrost("STORE-001", "COOLER-01", At(5, 0), "1"), Defrost("STORE-001", "COOLER-01", At(5, 5), "2"),
            Defrost("STORE-001", "COOLER-01", At(5, 6), "\"on\""), Defrost("STORE-001", "COOLER-01", At(5, 20), "0")]));

        Assert.Equal(At(5, 30), alert.RaisedAt);
    }

    /// <summary>A defrost from 04:50 to 05:10 and a warm run from 05:00: only its 10 minutes inside the run are left out.</summary>
    [Fact]
    public async Task A_defrost_that_began_before_the_warm_run_is_left_out_only_from_the_run_start()
    {
        await using var db = await postgres.DatabaseAsync();

        var alert = Assert.Single(await Find(db, TenMinutes, [
            .. Readings("STORE-001", "COOLER-01", At(4, 45), [.. Repeat("3.0", 15), .. Repeat("6.0", 31)]),
            Defrost("STORE-001", "COOLER-01", At(4, 50), "1"), Defrost("STORE-001", "COOLER-01", At(5, 10), "0")]));

        Assert.Equal((At(5, 0), At(5, 20)), (alert.EvidenceFrom, alert.RaisedAt));
    }

    /// <summary>A sensor reporting every 20 minutes: a reading inside a defrost is judged on the defrost so far, not all of it.</summary>
    [Fact]
    public async Task A_reading_inside_a_defrost_leaves_out_only_the_defrost_so_far()
    {
        await using var db = await postgres.DatabaseAsync();

        var alert = Assert.Single(await Find(db, TenMinutes, [
            Reading("STORE-001", "COOLER-01", At(5, 0), "6.0"), Reading("STORE-001", "COOLER-01", At(5, 20), "6.0"),
            Defrost("STORE-001", "COOLER-01", At(5, 15), "1"), Defrost("STORE-001", "COOLER-01", At(5, 30), "0")]));

        Assert.Equal(At(5, 20), alert.RaisedAt); // 20 minutes warm, 5 of them defrosting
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

    // --- files that came but were not read, and rows set aside ---

    /// <summary>The file came, so it is not missing; but none of its rows were stored, so it is not quietly accepted either.</summary>
    [Theory]
    [InlineData("Rejected", true)]
    [InlineData("TooLarge", true)]
    [InlineData("Refused", true)]
    [InlineData("Empty", true)]
    [InlineData("Duplicate", false)]
    [InlineData("Processed", false)]
    public async Task A_file_received_but_not_read_raises_one_warning_and_is_not_also_missing(string outcome, bool alerts)
    {
        await using var db = await postgres.DatabaseAsync();

        var found = await Find(db, TenMinutes, [
            .. ExportsExcept("STORE-001", At(19, 0)), Received("STORE-001", At(19, 0), lines: 0, outcome: outcome),
            Reading("STORE-001", "COOLER-01", At(23, 59), "3.0")]);

        Assert.Equal(alerts, found.Count == 1);
        Assert.All(found, a => Assert.Equal(("STORE-001", AlertRules.FileNotRead, "pos_STORE-001_20261123_1900.csv", "warning"),
            (a.StoreId, a.Rule, a.AssetId, a.Severity)));
        Assert.All(found, a => Assert.Contains($"\"outcome\": \"{outcome}\"", a.Detail, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_file_not_read_alerts_with_the_agents_reason_cut_to_200_characters()
    {
        await using var db = await postgres.DatabaseAsync();
        var reason = "column 'Price' (for UnitPrice) is not in the header. The header has: " + new string('x', 250);

        var alert = Assert.Single(await Find(db, TenMinutes, [
            .. ExportsExcept("STORE-001", At(19, 0)), Received("STORE-001", At(19, 0), lines: 0, outcome: "Rejected", detail: reason),
            Reading("STORE-001", "COOLER-01", At(23, 59), "3.0")]));

        using var detail = JsonDocument.Parse(alert.Detail);
        Assert.Equal(reason[..200], detail.RootElement.GetProperty("reason").GetString());
    }

    [Fact]
    public async Task Quarantined_rows_raise_one_alert_per_read_with_that_reads_count()
    {
        await using var db = await postgres.DatabaseAsync();

        var alert = Assert.Single(await Find(db, TenMinutes, [
            .. ExportsExcept("STORE-001", At(19, 0)), Received("STORE-001", At(19, 0), lines: 11, quarantined: 2),
            Reading("STORE-001", "COOLER-01", At(23, 59), "3.0")]));

        Assert.Equal((AlertRules.RowsQuarantined, "pos_STORE-001_20261123_1900.csv", "info"), (alert.Rule, alert.AssetId, alert.Severity));
        Assert.Contains("\"quarantined\": 2", alert.Detail, StringComparison.Ordinal);
    }

    /// <summary>
    /// The renamed column end to end, through the real parts: the edge's parser rejects the till's
    /// file, its outbox records it, the envelope carries it, and the cloud raises the alert.
    /// </summary>
    [Fact]
    public async Task A_till_file_with_a_renamed_column_reaches_the_cloud_as_a_file_not_read_alert()
    {
        await using var db = await postgres.DatabaseAsync();
        var state = Directory.CreateTempSubdirectory("storebridge-renamed-");
        try
        {
            const string file = "pos_STORE-001_20261123_1900.csv";
            var csv = "Invoice,StockCode,Description,Quantity,InvoiceDate,UnitPrice,Customer ID,Country\n"
                + "00132700001,4087,TOMATOES ON THE VINE 500G,2,2026-11-23 19:03:00,3.27,,United Kingdom\n";
            using var stream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(csv));
            var parsed = EdgeAgent.Pos.PosCsvParser.Parse(stream, new EdgeAgent.Pos.PosColumnMap(), "STORE-001", file, TimeZoneInfo.Utc);
            Assert.True(parsed.FileRejected);

            using var outbox = new Outbox(state.FullName, "STORE-001", TimeProvider.System, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
            outbox.SaveFileRead<EdgeAgent.Pos.PosLine>("POS", new EdgeAgent.FileDrop.LedgerEntry($"/drop/{file}", csv.Length,
                new DateTime(2026, 11, 23, 19, 0, 4, DateTimeKind.Utc), "aa11", EdgeAgent.FileDrop.FileOutcome.Rejected,
                parsed.RejectedReason, DateTimeOffset.UtcNow), read: null);
            var sent = Assert.Single(outbox.Unsent(10));

            var alert = Assert.Single(await Find(db, TenMinutes, [Messages.Raw("STORE-001", OutboxSender.Envelope(sent, "STORE-001"), 0)]));

            Assert.Equal((AlertRules.FileNotRead, file), (alert.Rule, alert.AssetId));
        }
        finally
        {
            state.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task An_agents_status_never_moves_the_stores_clock_so_it_raises_no_alert()
    {
        await using var db = await postgres.DatabaseAsync();
        // A day with one export missing, then the agent's own status messages, sent a week later:
        // with an event time they would move the store's clock to their day, whose slots all lack a file.
        var statuses = Enumerable.Range(0, 5).Select(i => Messages.Raw("STORE-001",
            AgentStatus.Message("STORE-001", new Backlog(0, 0, null), Day.AddDays(7).AddMinutes(i), 60, "Europe/London"), _offset++));
        // A sale at 22:30 sets the store's clock past every slot of the day, as a real day's sales do.
        var alerts = await Find(db, TenMinutes, [.. ExportsExcept("STORE-001", At(19, 0)), Sale("STORE-001", At(22, 30)), .. statuses]);

        var alert = Assert.Single(alerts);
        Assert.Equal((AlertRules.MissingExport, At(19, 0)), (alert.Rule, alert.EvidenceFrom));
    }

    [Fact]
    public async Task Raising_tells_the_dashboard_once_per_store_with_a_new_alert_and_not_when_nothing_is_new()
    {
        await using var db = await postgres.DatabaseAsync();
        await new EventStore(db.Ingest).StoreAsync([
            .. Readings("STORE-001", "COOLER-01", At(5, 0), Repeat("8.0", 15)),
            .. Readings("STORE-001", "COOLER-02", At(5, 0), Repeat("8.0", 15)),
            .. Readings("STORE-002", "COOLER-01", At(5, 0), Repeat("8.0", 15)),
            .. Readings("STORE-003", "COOLER-01", At(5, 0), Repeat("3.0", 15))], Ct);
        var rules = new AlertRules(db.Ingest, TenMinutes);
        await using var notices = await HeardNotices.ListenAsync(db.Reader, Ct);

        Assert.Equal(3, (await rules.RaiseAsync(null, Ct)).Count);
        Assert.Equal(["alerts STORE-001", "alerts STORE-002"], (await notices.TakeAsync(Ct)).Order());

        Assert.Empty(await rules.RaiseAsync(null, Ct));
        Assert.Empty(await rules.RaiseAsync(["STORE-001", "STORE-003"], Ct)); // as after a batch: checked, nothing new
        Assert.Empty(await notices.TakeAsync(Ct)); // already stored: nothing changed, nothing to re-read
    }

    [Fact]
    public async Task Raising_again_stores_nothing_new_returns_what_it_stored_and_the_reader_sees_only_its_store()
    {
        await using var db = await postgres.DatabaseAsync();
        await new EventStore(db.Ingest).StoreAsync([
            .. Readings("STORE-001", "COOLER-01", At(5, 0), Repeat("8.0", 15)),
            .. Readings("STORE-002", "COOLER-01", At(5, 0), Repeat("8.0", 15))], Ct);
        var rules = new AlertRules(db.Ingest, TenMinutes);

        // What comes back is what was stored, column for column: the consumer logs each one (ADR 014).
        var raised = await rules.RaiseAsync(null, Ct);
        Assert.Equal((await rules.FindAsync(null, Ct)).OrderBy(a => a.StoreId), raised.OrderBy(a => a.StoreId));
        Assert.Equal(("STORE-002", "cooler_warm", "COOLER-01", At(5, 0), At(5, 10), "critical"),
            raised.Where(a => a.StoreId == "STORE-002").Select(a => (a.StoreId, a.Rule, a.AssetId, a.EvidenceFrom, a.RaisedAt, a.Severity)).Single());
        Assert.Empty(await rules.RaiseAsync(null, Ct));
        Assert.Empty(await rules.RaiseAsync(["STORE-001"], Ct));

        await using var connection = await db.Reader.OpenConnectionAsync(Ct);
        await using var tx = await connection.BeginTransactionAsync(Ct);
        await StoreScope.EnterAsync(tx, "STORE-002", Ct);
        await using var read = new Npgsql.NpgsqlCommand("SELECT string_agg(store_id, ',') FROM alerts", connection, tx);
        Assert.Equal("STORE-002", await read.ExecuteScalarAsync(Ct));
    }
}
