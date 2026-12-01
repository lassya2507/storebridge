using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using CloudService.Storage;
using EdgeAgent.Sending;
using EdgeAgent.Storage;

namespace CloudService.Tests;

/// <summary>
/// The cooler chart's data (item 6b): each cooler in five-minute buckets, lowest and highest, the
/// defrosts reported, over the 24 hours up to the store's latest reading, read under RLS. Readings go
/// in through the consumer's own store, as the edge sends them.
/// </summary>
public sealed partial class DashboardTests
{
    private static readonly DateTimeOffset Day = new(2026, 11, 23, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task A_cooler_is_read_in_five_minute_buckets_with_its_lowest_and_highest_and_its_defrosts()
    {
        await StoreReadingsAsync("STORE-001",
            ("COOLER-01", "air_temperature_c", Day.AddHours(12), "3.0"),
            ("COOLER-01", "air_temperature_c", Day.AddHours(12).AddMinutes(2), "6.5"),
            ("COOLER-01", "air_temperature_c", Day.AddHours(12).AddMinutes(4), "4.0"),
            ("COOLER-01", "defrost_active", Day.AddHours(12).AddMinutes(6), "1"),
            ("COOLER-01", "air_temperature_c", Day.AddHours(12).AddMinutes(7), "7.0"),
            ("COOLER-01", "air_temperature_c", Day.AddHours(12).AddMinutes(11), "\"n/a\""), // not a number: left out
            ("COOLER-01", "air_temperature_c", Day.AddHours(12).AddMinutes(12), "3.5"),
            ("COOLER-02", "air_temperature_c", Day.AddHours(12).AddMinutes(1), "2.0"));
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        var view = await ReadCoolersAsync(client, cookie);

        Assert.Equal(5.0m, view.GetProperty("limitC").GetDecimal()); // the cooler rule's limit, as shipped
        Assert.Equal(Day.AddHours(12).AddMinutes(12), view.GetProperty("to").GetDateTimeOffset()); // the store's latest reading
        Assert.Equal(Day.AddHours(-12).AddMinutes(12), view.GetProperty("from").GetDateTimeOffset());
        var coolers = view.GetProperty("coolers").EnumerateArray().ToList();
        Assert.Equal(["COOLER-01", "COOLER-02"], coolers.Select(c => c.GetProperty("assetId").GetString()));
        var buckets = coolers[0].GetProperty("buckets").EnumerateArray()
            .Select(b => (b.GetProperty("at").GetDateTimeOffset(), Num(b, "minC"), Num(b, "maxC"), b.GetProperty("defrosting").GetBoolean()))
            .ToList();
        Assert.Equal([
            (Day.AddHours(12), 3.0m, 6.5m, false),
            (Day.AddHours(12).AddMinutes(5), 7.0m, 7.0m, true),
            (Day.AddHours(12).AddMinutes(10), 3.5m, 3.5m, false),
        ], buckets);
    }

    [Fact]
    public async Task The_chart_covers_the_24_hours_up_to_this_stores_latest_reading_and_none_of_another_stores()
    {
        await StoreReadingsAsync("STORE-001",
            ("COOLER-01", "air_temperature_c", Day.AddHours(-13), "3.0"), // 25 hours before the latest: out
            ("COOLER-01", "air_temperature_c", Day.AddHours(-11), "3.2"),
            ("COOLER-01", "air_temperature_c", Day.AddHours(12), "3.4"));
        await StoreReadingsAsync("STORE-002",
            ("COOLER-09", "air_temperature_c", Day.AddDays(3), "20.0")); // later, hotter, and not this store's
        var (_, client) = await StartAsync();

        var view = await ReadCoolersAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Equal(Day.AddHours(12), view.GetProperty("to").GetDateTimeOffset()); // STORE-002's reading moves nothing
        var cooler = Assert.Single(view.GetProperty("coolers").EnumerateArray());
        Assert.Equal("COOLER-01", cooler.GetProperty("assetId").GetString());
        Assert.Equal([3.2m, 3.4m], cooler.GetProperty("buckets").EnumerateArray().Select(b => Num(b, "maxC")!.Value));
    }

    [Fact]
    public async Task A_store_with_no_readings_has_no_coolers_and_no_window()
    {
        var (_, client) = await StartAsync();
        var view = await ReadCoolersAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Empty(view.GetProperty("coolers").EnumerateArray());
        Assert.Equal(JsonValueKind.Null, view.GetProperty("to").ValueKind);
    }

    [Fact]
    public async Task A_stored_batch_rings_its_own_stores_pages_to_read_the_coolers()
    {
        var (app, client) = await StartAsync();
        await ListenerPidAsync();
        var pageA = await ConnectAsync(app, await SignInAsync(client, "STORE-001", KeyA));
        var pageB = await ConnectAsync(app, await SignInAsync(client, "STORE-002", KeyB));

        await StoreReadingsAsync("STORE-001", ("COOLER-01", "air_temperature_c", Day.AddHours(12), "3.0"));

        Assert.Equal(Changes.Events, await NextAsync(pageA));
        await QuietAsync(pageB);
    }

    private static decimal? Num(JsonElement bucket, string name) =>
        bucket.GetProperty(name).ValueKind == JsonValueKind.Null ? null : bucket.GetProperty(name).GetDecimal();

    private static async Task<JsonElement> ReadCoolersAsync(HttpClient client, string cookie)
    {
        using var response = await GetAsync(client, "/api/stores/STORE-001/coolers", cookie);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return await response.Content.ReadFromJsonAsync<JsonElement>(Ct);
    }

    /// <summary>Sensor readings as the edge sends them (its own envelope code), stored by the consumer's store.</summary>
    private async Task StoreReadingsAsync(string store, params (string Cooler, string Metric, DateTimeOffset At, string Value)[] readings)
    {
        var messages = readings.Select(r =>
        {
            var offset = _offset++;
            var payload = $$"""{"IdempotencyKey":"k{{offset}}","StoreId":"{{store}}","AssetId":"{{r.Cooler}}","Metric":"{{r.Metric}}","Value":{{r.Value}},"OccurredAtUtc":"{{r.At:O}}","SourceFile":"c.csv","SourceRow":1}""";
            return Messages.Raw(store, OutboxSender.Envelope(
                new OutboxEvent(offset + 1, $"reading-{store}-{offset}", "Cooler", "SensorReading", $"cooler_{store}_{r.Cooler}.csv", payload, Messages.StoredAt), store), offset);
        }).ToList();
        Assert.Equal(readings.Length, (await new EventStore(_db.Ingest).StoreAsync(messages, Ct)).Stored);
    }
}
