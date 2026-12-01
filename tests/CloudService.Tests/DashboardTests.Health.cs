using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using CloudService.Storage;
using EdgeAgent.Sending;
using EdgeAgent.Storage;

namespace CloudService.Tests;

/// <summary>
/// The data-health panel's data (item 6c1): per feed, its records, its files by outcome and when it
/// was last heard; the rows set aside, by reason; the cloud's own refusals; the agent's dead letters.
/// The last 24 hours of the cloud's clock, one store only, names and counts, never a row's content.
/// </summary>
public sealed partial class DashboardTests
{
    private static (string, string, string, string) Ev(string type, string connector, string source, string payload) => (type, connector, source, payload);

    // The body's store must be the envelope's: the cloud rejects an event that claims another store.
    private static string Quarantined(string source, int row, string reason, int part = 1, int parts = 1, string store = "STORE-001") =>
        $$"""{"StoreId":"{{store}}","Source":"{{source}}","Row":{{row}},"Reason":{{JsonSerializer.Serialize(reason)}},"Content":"secret till row","Part":{{part}},"Parts":{{parts}},"QuarantineKey":"q{{row}}","ContentSha256":"x"}""";

    private static string Received(string source, string outcome, string store = "STORE-001") =>
        $$"""{"StoreId":"{{store}}","Source":"{{source}}","Outcome":"{{outcome}}","Lines":3,"Quarantined":0,"SizeBytes":10,"LastWriteUtc":"2026-11-23T12:00:00Z"}""";

    [Fact]
    public async Task The_health_panel_counts_each_feeds_records_and_files_and_the_rows_set_aside_by_reason_for_this_store_only()
    {
        const string Line = """{"Invoice":"1"}""";
        await StoreEventsAsync("STORE-001",
            Ev("FileReceived", "POS", "pos_0730.csv", Received("pos_0730.csv", "Processed")),
            Ev("FileReceived", "POS", "pos_0800.csv", Received("pos_0800.csv", "Rejected")),
            Ev("PosLine", "POS", "pos_0730.csv", Line), Ev("PosLine", "POS", "pos_0730.csv", Line), Ev("PosLine", "POS", "pos_0730.csv", Line),
            Ev("FileReceived", "Cooler", "cooler_1.csv", Received("cooler_1.csv", "Processed")),
            Ev("FileReceived", "Cooler", "cooler_1.csv", Received("cooler_1.csv", "Processed")), // the log, read again as it grew
            Ev("SensorReading", "Cooler", "cooler_1.csv", Line), Ev("SensorReading", "Cooler", "cooler_1.csv", Line),
            Ev("Quarantined", "POS", "pos_bad.csv", Quarantined("pos_bad.csv", 4, "malformed quoting", part: 1, parts: 2)),
            Ev("Quarantined", "POS", "pos_bad.csv", Quarantined("pos_bad.csv", 4, "malformed quoting", part: 2, parts: 2)), // the same row, part 2
            Ev("Quarantined", "POS", "pos_bad.csv", Quarantined("pos_bad.csv", 9, "malformed quoting")),
            Ev("Quarantined", "POS", "pos_0730.csv", Quarantined("pos_0730.csv", 2, "'Quantity' is zero")),
            Ev("Resolved", "Cooler", "cooler_1.csv", """{"StoreId":"STORE-001","Source":"cooler_1.csv","Row":7,"Reason":"cut off"}"""),
            Ev("DeadLettered", "POS", "pos_0730.csv", """{"StoreId":"STORE-001","Key":"k","Type":"PosLine","Bytes":2000000,"Reason":"too large"}"""));
        await StoreEventsAsync("STORE-002", // plenty, none of it STORE-001's
            Ev("FileReceived", "POS", "pos_x.csv", Received("pos_x.csv", "Empty", "STORE-002")), Ev("PosLine", "POS", "pos_x.csv", Line),
            Ev("Quarantined", "POS", "pos_x.csv", Quarantined("pos_x.csv", 1, "another store's reason", store: "STORE-002")));
        Assert.Equal(1, (await new EventStore(_db.Ingest).StoreAsync([Messages.Raw("STORE-001", "not json", 900)], Ct)).Rejected);
        Assert.Equal(1, (await new EventStore(_db.Ingest).StoreAsync([Messages.Raw("STORE-002", "not json", 901)], Ct)).Rejected);
        var (_, client) = await StartAsync();

        var health = await ReadHealthAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        var feeds = health.GetProperty("feeds").EnumerateArray().ToDictionary(f => f.GetProperty("connector").GetString()!);
        Assert.Equal(["Cooler", "POS"], feeds.Keys.Order());
        Assert.Equal(3, feeds["POS"].GetProperty("records").GetInt32());
        Assert.Equal([("Processed", 1, 1), ("Rejected", 1, 1)], Outcomes(feeds["POS"]));
        Assert.Equal(2, feeds["Cooler"].GetProperty("records").GetInt32());
        Assert.Equal([("Processed", 1, 2)], Outcomes(feeds["Cooler"])); // one file, read twice
        var storedAt = DateTimeOffset.Parse(Messages.StoredAt, System.Globalization.CultureInfo.InvariantCulture);
        var last = feeds["POS"].GetProperty("lastReceivedAt").GetDateTimeOffset();
        Assert.Equal((last - storedAt).TotalSeconds, feeds["POS"].GetProperty("lastDelaySeconds").GetDouble(), 0.01); // agent stored → cloud stored

        Assert.Equal(3, health.GetProperty("quarantinedRows").GetInt32()); // a row in two parts counts once
        Assert.Equal(1, health.GetProperty("resolved").GetInt32());
        Assert.Equal(1, health.GetProperty("deadLettered").GetInt32());
        var reasons = health.GetProperty("reasons").EnumerateArray()
            .Select(r => (r.GetProperty("reason").GetString(), r.GetProperty("rows").GetInt32(), r.GetProperty("lastSource").GetString())).ToList();
        Assert.Equal([("malformed quoting", 2, "pos_bad.csv"), ("'Quantity' is zero", 1, "pos_0730.csv")], reasons);
        var rejected = Assert.Single(health.GetProperty("rejected").EnumerateArray());
        Assert.Equal(1, rejected.GetProperty("messages").GetInt32());

        var text = health.GetRawText();
        Assert.DoesNotContain("secret till row", text, StringComparison.Ordinal); // a row's content never leaves the database
        Assert.DoesNotContain("another store", text, StringComparison.Ordinal);
        Assert.DoesNotContain("pos_x.csv", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task The_health_panel_covers_the_last_24_hours_of_the_clouds_clock()
    {
        await StoreEventsAsync("STORE-001",
            Ev("PosLine", "POS", "pos_old.csv", """{"Invoice":"1"}"""),
            Ev("Quarantined", "POS", "pos_old.csv", Quarantined("pos_old.csv", 1, "old reason")),
            Ev("PosLine", "POS", "pos_new.csv", """{"Invoice":"2"}"""));
        await using (var age = _db.Admin.CreateCommand("UPDATE events SET received_at = now() - interval '25 hours' WHERE source = 'pos_old.csv'"))
        {
            Assert.Equal(2, await age.ExecuteNonQueryAsync(Ct));
        }
        var (_, client) = await StartAsync();

        var health = await ReadHealthAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        var pos = Assert.Single(health.GetProperty("feeds").EnumerateArray());
        Assert.Equal(1, pos.GetProperty("records").GetInt32());
        Assert.Equal(0, health.GetProperty("quarantinedRows").GetInt32());
        Assert.Empty(health.GetProperty("reasons").EnumerateArray());
        var now = health.GetProperty("now").GetDateTimeOffset();
        Assert.InRange(now - pos.GetProperty("lastReceivedAt").GetDateTimeOffset(), TimeSpan.Zero, TimeSpan.FromMinutes(5));
    }

    [Fact]
    public async Task The_health_panel_gives_the_agents_latest_word_and_leaves_its_statuses_out_of_the_feeds()
    {
        await StoreEventsAsync("STORE-001", Ev("PosLine", "POS", "pos_0730.csv", """{"Invoice":"1"}"""));
        await StoreStatusAsync("STORE-001", new Backlog(11, 1, "2026-11-30T19:00:00.0000000+00:00"), Day.AddDays(7));
        await StoreStatusAsync("STORE-001", new Backlog(0, 1, null), Day.AddDays(7).AddMinutes(1)); // the latest
        await StoreStatusAsync("STORE-002", new Backlog(999, 0, null), Day.AddDays(7).AddMinutes(2)); // another store's
        var (_, client) = await StartAsync();

        var health = await ReadHealthAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Equal(["POS"], health.GetProperty("feeds").EnumerateArray().Select(f => f.GetProperty("connector").GetString()));
        var agent = health.GetProperty("agent");
        Assert.Equal((0L, 1L, JsonValueKind.Null, 60), (agent.GetProperty("pending").GetInt64(), agent.GetProperty("dead").GetInt64(),
            agent.GetProperty("oldestStoredAt").ValueKind, agent.GetProperty("everySeconds").GetInt32()));
        Assert.InRange(health.GetProperty("now").GetDateTimeOffset() - agent.GetProperty("lastHeardAt").GetDateTimeOffset(), TimeSpan.Zero, TimeSpan.FromMinutes(5));
        Assert.Equal(("Europe/London", true, "Europe/London"), (agent.GetProperty("timeZone").GetString(),
            agent.GetProperty("sameTimeZone").GetBoolean(), health.GetProperty("storeTimeZone").GetString()));
    }

    [Theory]
    [InlineData("Europe/London", true)]
    [InlineData("GB", true)]                       // another name for the same clock
    [InlineData("Asia/Kolkata", false)]            // the agent reads the till in another zone: the sales half hours would be wrong
    [InlineData("Mars/Olympus_Mons", false)]       // a name no machine knows
    [InlineData("../../../etc/passwd", false)]     // from the store, so never looked up as a path
    [InlineData(null, null)]                       // an agent that does not say is not judged
    public async Task The_agents_time_zone_is_checked_against_the_dashboards(string? theirs, bool? same)
    {
        await StoreStatusAsync("STORE-001", new Backlog(0, 0, null), Day.AddDays(7), theirs);
        var (_, client) = await StartAsync();

        var agent = (await ReadHealthAsync(client, await SignInAsync(client, "STORE-001", KeyA))).GetProperty("agent");

        Assert.Equal(theirs, agent.GetProperty("timeZone").ValueKind == JsonValueKind.Null ? null : agent.GetProperty("timeZone").GetString());
        Assert.Equal(same, agent.GetProperty("sameTimeZone").ValueKind == JsonValueKind.Null ? null : agent.GetProperty("sameTimeZone").GetBoolean());
    }

    [Fact]
    public async Task A_store_whose_agent_has_said_nothing_has_no_agent_in_its_health()
    {
        await StoreEventsAsync("STORE-001", Ev("PosLine", "POS", "pos_0730.csv", """{"Invoice":"1"}"""));
        var (_, client) = await StartAsync();
        var health = await ReadHealthAsync(client, await SignInAsync(client, "STORE-001", KeyA));
        Assert.Equal(JsonValueKind.Null, health.GetProperty("agent").ValueKind);
    }

    /// <summary>An agent status as the edge makes it (its own code), stored by the consumer's store.</summary>
    private async Task StoreStatusAsync(string store, Backlog backlog, DateTimeOffset now, string? timeZone = "Europe/London")
    {
        var message = Messages.Raw(store, AgentStatus.Message(store, backlog, now, 60, timeZone), _offset++);
        Assert.Equal(1, (await new EventStore(_db.Ingest).StoreAsync([message], Ct)).Stored);
    }

    private static List<(string?, int, int)> Outcomes(JsonElement feed) => feed.GetProperty("files").EnumerateArray()
        .Select(f => (f.GetProperty("outcome").GetString(), f.GetProperty("files").GetInt32(), f.GetProperty("reads").GetInt32())).ToList();

    private static async Task<JsonElement> ReadHealthAsync(HttpClient client, string cookie)
    {
        using var response = await GetAsync(client, "/api/stores/STORE-001/health", cookie);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return await response.Content.ReadFromJsonAsync<JsonElement>(Ct);
    }

    /// <summary>Events of any type as the edge sends them (its own envelope code), stored by the consumer's store.</summary>
    private async Task StoreEventsAsync(string store, params (string Type, string Connector, string Source, string Payload)[] events)
    {
        var messages = events.Select(e =>
        {
            var offset = _offset++;
            return Messages.Raw(store, OutboxSender.Envelope(
                new OutboxEvent(offset + 1, $"{e.Type}-{store}-{offset}", e.Connector, e.Type, e.Source, e.Payload, Messages.StoredAt), store), offset);
        }).ToList();
        Assert.Equal(events.Length, (await new EventStore(_db.Ingest).StoreAsync(messages, Ct)).Stored);
    }
}
