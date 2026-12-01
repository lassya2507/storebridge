using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.Options;

namespace CloudService.Tests;

/// <summary>
/// The sales panel's data (item 6d): each half hour's sales, cancellations apart, and receipts, by
/// when each sale happened, over the 24 hours up to the store's latest sale, read under RLS. Lines go
/// in through the consumer's own store, as the edge sends them.
/// </summary>
public sealed partial class DashboardTests
{
    [Fact]
    public async Task A_half_hours_sales_sum_its_lines_with_cancellations_apart_and_count_its_receipts()
    {
        var noon = Day.AddHours(12);
        await StoreSalesAsync("STORE-001",
            ("100", 2, "1.50", noon),                    // one receipt, two lines: 3.00 + 2.25
            ("100", 1, "2.25", noon.AddMinutes(5)),
            ("101", 3, "1.00", noon.AddMinutes(10)),     // a receipt with a returned line: 3.00 - 2.00
            ("101", -1, "2.00", noon.AddMinutes(10)),
            ("C102", -1, "4.00", noon.AddMinutes(20)),   // a cancellation: apart, as 4.00
            ("103", 1, "\"n/a\"", noon.AddMinutes(40)),  // a price that is not a number: left out
            ("104", 1, "10.00", noon.AddMinutes(45)),
            ("105", 1, "0.99", noon.AddMinutes(90)));    // 13:00 to 13:30 sold nothing: no bucket
        var (_, client) = await StartAsync(("CloudService:Dashboard:Currency", "EUR"));

        var view = await ReadSalesAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Equal("EUR", view.GetProperty("currency").GetString());
        Assert.Equal(30, view.GetProperty("bucketMinutes").GetInt32());
        // London in November is on UTC; the store's hours as shipped, 07:00 to 22:00.
        Assert.Equal("2026-11-23", view.GetProperty("day").GetString());
        Assert.Equal((Day.AddHours(7), Day.AddHours(22)), (At(view, "opens"), At(view, "closes")));
        Assert.Equal((Day.AddHours(7), Day.AddHours(22)), (At(view, "from"), At(view, "to")));
        Assert.Equal(noon.AddMinutes(90), At(view, "latestSaleAt"));
        Assert.Equal([
            (noon, 6.25m, 4.00m, 2),
            (noon.AddMinutes(30), 10.00m, 0m, 1),
            (noon.AddMinutes(90), 0.99m, 0m, 1),
        ], Buckets(view));
    }

    [Fact]
    public async Task Sales_fall_in_the_half_hour_they_happened_on_this_stores_latest_trading_day_and_none_of_another_stores()
    {
        await StoreSalesAsync("STORE-001", ("200", 1, "5.00", Day.AddHours(12)));
        // Arriving later, as after an outage: each lands in the half hour it happened in.
        await StoreSalesAsync("STORE-001",
            ("201", 1, "3.00", Day.AddHours(9).AddMinutes(10)),
            ("202", 1, "7.00", Day.AddHours(-4)));       // the day before: not this trading day
        await StoreSalesAsync("STORE-002", ("900", 1, "999.00", Day.AddDays(3))); // later, bigger, and not this store's
        var (_, client) = await StartAsync();

        var view = await ReadSalesAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Equal("GBP", view.GetProperty("currency").GetString()); // as shipped
        Assert.Equal("2026-11-23", view.GetProperty("day").GetString()); // STORE-002's sale moves nothing
        Assert.Equal([(Day.AddHours(9), 3.00m, 0m, 1), (Day.AddHours(12), 5.00m, 0m, 1)], Buckets(view));
    }

    [Fact]
    public async Task The_day_and_its_half_hours_are_the_stores_own_clocks_and_sales_outside_its_hours_still_count()
    {
        // Kathmandu is 5 h 45 min ahead of UTC: its half hours start at :15 and :45 UTC, and its days at 18:15 UTC.
        await StoreSalesAsync("STORE-001",
            ("300", 1, "1.00", Day.AddHours(-6).AddMinutes(10)),  // 23:55 on the 22nd there: the day before
            ("301", 1, "2.00", Day.AddHours(-6).AddMinutes(20)),  // 00:05 on the 23rd, before opening: counted
            ("302", 1, "3.00", Day.AddHours(4)),                  // 09:45
            ("303", 1, "4.00", Day.AddHours(18).AddMinutes(10))); // 23:55 on the 23rd, after closing
        var (_, client) = await StartAsync(("CloudService:Dashboard:StoreTimeZone", "Asia/Kathmandu"), ("CloudService:Dashboard:Closes", "21:00"));
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        var view = await ReadSalesAsync(client, cookie);

        Assert.Equal("2026-11-23", view.GetProperty("day").GetString());
        Assert.Equal((Day.AddHours(1).AddMinutes(15), Day.AddHours(15).AddMinutes(15)), (At(view, "opens"), At(view, "closes"))); // 07:00 and 21:00 there
        Assert.Equal((Day.AddHours(-6).AddMinutes(15), Day.AddHours(18).AddMinutes(15)), (At(view, "from"), At(view, "to"))); // widened to the sales outside the hours
        Assert.Equal([
            (Day.AddHours(-6).AddMinutes(15), 2.00m, 0m, 1),
            (Day.AddHours(3).AddMinutes(45), 3.00m, 0m, 1),
            (Day.AddHours(17).AddMinutes(45), 4.00m, 0m, 1),
        ], Buckets(view));

        // Ten minutes later by UTC, but past midnight there: a new trading day, though the UTC date is the same.
        await StoreSalesAsync("STORE-001", ("304", 1, "5.00", Day.AddHours(18).AddMinutes(20)));
        view = await ReadSalesAsync(client, cookie);
        Assert.Equal("2026-11-24", view.GetProperty("day").GetString());
        Assert.Equal([(Day.AddHours(18).AddMinutes(15), 5.00m, 0m, 1)], Buckets(view));
    }

    [Fact]
    public async Task On_the_day_the_clocks_go_forward_an_opening_the_clock_skipped_is_the_first_time_after_it()
    {
        // London, 29 March 2026: at 01:00 GMT the clocks go to 02:00 BST, so 01:00 that day never happens.
        var spring = new DateTimeOffset(2026, 3, 29, 0, 0, 0, TimeSpan.Zero);
        await StoreSalesAsync("STORE-001", ("500", 1, "1.00", spring.AddHours(10))); // 11:00 BST
        var (_, client) = await StartAsync(("CloudService:Dashboard:Opens", "01:00"));

        var view = await ReadSalesAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Equal("2026-03-29", view.GetProperty("day").GetString());
        Assert.Equal((spring.AddHours(1), spring.AddHours(21)), (At(view, "opens"), At(view, "closes"))); // 02:00 and 22:00 BST
        Assert.Equal([(spring.AddHours(10), 1.00m, 0m, 1)], Buckets(view));
    }

    [Fact]
    public async Task A_store_with_no_sales_has_no_day_and_no_buckets()
    {
        var (_, client) = await StartAsync();
        var view = await ReadSalesAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Empty(view.GetProperty("buckets").EnumerateArray());
        Assert.Equal(JsonValueKind.Null, view.GetProperty("day").ValueKind);
        Assert.Equal(JsonValueKind.Null, view.GetProperty("opens").ValueKind);
    }

    [Theory]
    [InlineData("Currency", "£")]
    [InlineData("StoreTimeZone", "Mars/Olympus_Mons")]
    [InlineData("Opens", "07:15")]                       // not on the half hour
    [InlineData("Opens", "7:00")]
    [InlineData("Closes", "06:30")]                      // before opening: hours past midnight are not supported
    [InlineData("Closes", "24:30")]
    public async Task A_currency_time_zone_or_hours_that_cannot_be_read_stop_the_server_at_start(string setting, string value)
    {
        await Assert.ThrowsAsync<OptionsValidationException>(() => BuildAsync(null, ($"CloudService:Dashboard:{setting}", value)));
    }

    [Fact]
    public async Task A_store_open_all_day_closes_at_24_00()
    {
        await StoreSalesAsync("STORE-001", ("400", 1, "1.00", Day.AddHours(3)));
        var (_, client) = await StartAsync(("CloudService:Dashboard:Opens", "00:00"), ("CloudService:Dashboard:Closes", "24:00"));

        var view = await ReadSalesAsync(client, await SignInAsync(client, "STORE-001", KeyA));

        Assert.Equal((Day, Day.AddDays(1)), (At(view, "opens"), At(view, "closes")));
    }

    private static DateTimeOffset At(JsonElement view, string name) => view.GetProperty(name).GetDateTimeOffset();

    private static List<(DateTimeOffset, decimal, decimal, int)> Buckets(JsonElement view) =>
        view.GetProperty("buckets").EnumerateArray()
            .Select(b => (b.GetProperty("at").GetDateTimeOffset(), b.GetProperty("sales").GetDecimal(),
                b.GetProperty("cancelled").GetDecimal(), b.GetProperty("receipts").GetInt32()))
            .ToList();

    private static async Task<JsonElement> ReadSalesAsync(HttpClient client, string cookie)
    {
        using var response = await GetAsync(client, "/api/stores/STORE-001/sales", cookie);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return await response.Content.ReadFromJsonAsync<JsonElement>(Ct);
    }

    /// <summary>Till lines as the edge sends them (a <c>PosLine</c> in its own envelope), stored by the consumer's store.</summary>
    private Task StoreSalesAsync(string store, params (string Invoice, int Quantity, string UnitPrice, DateTimeOffset At)[] lines) =>
        StoreEventsAsync(store, lines.Select((l, i) => Ev("PosLine", "POS", "pos.csv",
            $$"""{"IdempotencyKey":"line-{{l.Invoice}}-{{i}}","StoreId":"{{store}}","Invoice":"{{l.Invoice}}","Sku":"4087","Description":null,"Quantity":{{l.Quantity}},"UnitPrice":{{l.UnitPrice}},"OccurredAtUtc":"{{l.At:O}}","CustomerId":null,"Country":"United Kingdom","SourceFile":"pos.csv","SourceRow":{{i + 1}}}""")).ToArray());
}
