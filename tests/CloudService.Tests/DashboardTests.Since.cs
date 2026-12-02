using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using CloudService.Alerts;
using CloudService.Storage;
using EdgeAgent.Sending;
using EdgeAgent.Storage;

namespace CloudService.Tests;

/// <summary>
/// An alert is never changed (ADR 014), so the alerts answer reads from the events what has happened
/// since: a cooler back below its limit, a missing export arriving, a file not read being read after
/// the fix, a cut-off row completed. Each case beside one where nothing has, so a "since" that is
/// always there, or never, fails.
/// </summary>
public sealed partial class DashboardTests
{
    private const string Before = "2026-11-23T10:05:00+00:00";
    private const string Raised = "2026-11-23T10:20:00+00:00";
    private const string After = "2026-11-23T10:40:00+00:00";

    [Fact]
    public async Task An_alert_says_what_the_events_show_happened_since_and_nothing_when_nothing_has()
    {
        var ten = new DateTimeOffset(2026, 11, 23, 10, 0, 0, TimeSpan.Zero);
        string Reading(string cooler, int minute, decimal value, string metric = "air_temperature_c") =>
            $$"""{"IdempotencyKey":"k","StoreId":"STORE-001","AssetId":"{{cooler}}","Metric":"{{metric}}","Value":{{value}},"OccurredAtUtc":"{{ten.AddMinutes(minute):O}}","SourceFile":"c.csv","SourceRow":1}""";
        static string File(string source, string outcome, int lines = 3, int quarantined = 0) =>
            $$"""{"StoreId":"STORE-001","Source":"{{source}}","Outcome":"{{outcome}}","Lines":{{lines}},"Quarantined":{{quarantined}},"SizeBytes":10,"LastWriteUtc":"2026-11-23T10:00:00Z","Detail":null}""";
        const string Resolved = """{"StoreId":"STORE-001","Source":"pos_cut.csv","Row":4,"Reason":"cut off"}""";

        // Before the rules run: two coolers warm for 16 minutes, the first cold before and after, the
        // second reporting a defrost state of 0 (a number below the limit, not a temperature); the 09:00
        // and 09:30 exports missing; a file read once then refused, two others refused; rows set aside.
        var readings = Enumerable.Range(0, 16).SelectMany(m => new[]
            { Ev("SensorReading", "Cooler", "c1.csv", Reading("COOLER-01", m, 6.5m)), Ev("SensorReading", "Cooler", "c2.csv", Reading("COOLER-02", m, 6.5m)) });
        await StoreEventsAtAsync(Raised, [
            .. readings,
            Ev("SensorReading", "Cooler", "c1.csv", Reading("COOLER-01", -1, 3.0m)),
            Ev("SensorReading", "Cooler", "c2.csv", Reading("COOLER-02", 20, 0m, "defrost_active")),
            Ev("SensorReading", "Cooler", "c1.csv", Reading("COOLER-01", 16, 4.2m)),
            Ev("SensorReading", "Cooler", "c1.csv", Reading("COOLER-01", 17, 3.9m)),
            Ev(Outbox.FileReceivedType, "POS", "pos_fixed.csv", File("pos_fixed.csv", "Rejected")),
            Ev(Outbox.FileReceivedType, "POS", "pos_still.csv", File("pos_still.csv", "Rejected")),
            Ev(Outbox.FileReceivedType, "POS", "pos_cut.csv", File("pos_cut.csv", "Processed", quarantined: 1))]);
        await StoreEventsAtAsync(Before, Ev(Outbox.FileReceivedType, "POS", "pos_older.csv", File("pos_older.csv", "Processed")));
        await StoreEventsAtAsync(Raised, Ev(Outbox.FileReceivedType, "POS", "pos_older.csv", File("pos_older.csv", "Rejected")));
        var rules = new RuleOptions { CoolerMinutes = 10, ExportFirstSlot = new(9, 0, 0), ExportLastSlot = new(9, 30, 0) };
        Assert.Equal(8, (await new AlertRules(_db.Ingest, rules).RaiseAsync(null, Ct)).Count);

        // After: the 09:00 export arrives late, the refused file is read once its column is mapped, the
        // cut row is completed; another refused file is refused again; in another file a row is
        // completed, which is not this alert's.
        await StoreEventsAtAsync(After,
            Ev(Outbox.FileReceivedType, "POS", "pos_STORE-001_20261123_0900.csv", File("pos_STORE-001_20261123_0900.csv", "Processed", lines: 12)),
            Ev(Outbox.FileReceivedType, "POS", "pos_fixed.csv", File("pos_fixed.csv", "Processed", lines: 5)),
            Ev(Outbox.FileReceivedType, "POS", "pos_still.csv", File("pos_still.csv", "Rejected", lines: 0)),
            Ev("Resolved", "POS", "pos_cut.csv", Resolved),
            Ev("Resolved", "POS", "pos_other.csv", Resolved.Replace("pos_cut.csv", "pos_other.csv", StringComparison.Ordinal)));

        var (_, client) = await StartAsync();
        using var response = await GetAsync(client, "/api/stores/STORE-001/alerts", await SignInAsync(client, "STORE-001", KeyA));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var since = (await response.Content.ReadFromJsonAsync<JsonElement>(Ct)).EnumerateArray().ToDictionary(
            a => $"{a.GetProperty("rule").GetString()} {a.GetProperty("assetId").GetString()} {a.GetProperty("evidenceFrom").GetDateTimeOffset():HHmm}",
            a => a.GetProperty("since"));

        Assert.Equal(8, since.Count);
        var cooled = since["cooler_warm COOLER-01 1000"];
        Assert.Equal(("cooled", 4.2m), (cooled.GetProperty("what").GetString(), cooled.GetProperty("value_c").GetDecimal()));
        Assert.Equal(DateTimeOffset.Parse("2026-11-23T10:16:00Z", CultureInfo.InvariantCulture), cooled.GetProperty("at").GetDateTimeOffset());
        Assert.Equal(JsonValueKind.Null, since["cooler_warm COOLER-02 1000"].ValueKind);

        var arrived = since["missing_export pos-export 0900"];
        Assert.Equal(("arrived", "Processed", 12), (arrived.GetProperty("what").GetString(), arrived.GetProperty("outcome").GetString(), arrived.GetProperty("rows").GetInt32()));
        Assert.Equal(DateTimeOffset.Parse(After, CultureInfo.InvariantCulture), arrived.GetProperty("at").GetDateTimeOffset());
        Assert.Equal(JsonValueKind.Null, since["missing_export pos-export 0930"].ValueKind);

        var read = since["file_not_read pos_fixed.csv 1020"];
        Assert.Equal(("read", 5), (read.GetProperty("what").GetString(), read.GetProperty("rows").GetInt32()));
        Assert.Equal(DateTimeOffset.Parse(After, CultureInfo.InvariantCulture), read.GetProperty("at").GetDateTimeOffset());
        Assert.Equal(JsonValueKind.Null, since["file_not_read pos_older.csv 1020"].ValueKind); // read before it was refused, not since
        Assert.Equal(JsonValueKind.Null, since["file_not_read pos_still.csv 1020"].ValueKind); // refused again is not read

        var completed = since["rows_quarantined pos_cut.csv 1020"];
        Assert.Equal(("completed", 1), (completed.GetProperty("what").GetString(), completed.GetProperty("rows").GetInt32()));
        Assert.Equal(DateTimeOffset.Parse(After, CultureInfo.InvariantCulture), completed.GetProperty("at").GetDateTimeOffset());
    }

    /// <summary>Events as the edge sends them, stored by the agent at <paramref name="storedAt"/>.</summary>
    private async Task StoreEventsAtAsync(string storedAt, params (string Type, string Connector, string Source, string Payload)[] events)
    {
        var messages = events.Select(e =>
        {
            var offset = _offset++;
            return Messages.Raw("STORE-001", OutboxSender.Envelope(
                new OutboxEvent(offset + 1, $"{e.Type}-{offset}", e.Connector, e.Type, e.Source, e.Payload, storedAt), "STORE-001"), offset);
        }).ToList();
        Assert.Equal(events.Length, (await new EventStore(_db.Ingest).StoreAsync(messages, Ct)).Stored);
    }
}
