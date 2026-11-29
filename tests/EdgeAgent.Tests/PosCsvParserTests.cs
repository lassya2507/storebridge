using System.Text;
using System.Text.Json;
using EdgeAgent.Csv;
using EdgeAgent.Pos;

namespace EdgeAgent.Tests;

public sealed class PosCsvParserTests(ITestOutputHelper output)
{
    private const string Header = "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country";
    private const string Row1 = "00132700001,4087,TOMATOES ON THE VINE 500G,2,2026-11-23 07:03:00,3.27,,United Kingdom";
    private const string Row2 = "00132700002,5012,\"MILK, SEMI-SKIMMED 2L\",1,2026-11-23 07:05:00,1.45,12345,United Kingdom";

    private static readonly TimeZoneInfo London = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");

    private static CsvParseResult<PosLine> Parse(string text, PosColumnMap? map = null, string file = "pos_test.csv") =>
        Parse(Encoding.UTF8.GetBytes(text), map, file);

    private static CsvParseResult<PosLine> Parse(byte[] bytes, PosColumnMap? map = null, string file = "pos_test.csv")
    {
        using var stream = new MemoryStream(bytes);
        return PosCsvParser.Parse(stream, map ?? new PosColumnMap(), "STORE-001", file, London);
    }

    /// <summary>Never drop silently: every data row is either a line or quarantined.</summary>
    private static void AssertNothingLost(CsvParseResult<PosLine> result, int dataRows)
    {
        Assert.False(result.FileRejected, result.RejectedReason);
        Assert.Equal(dataRows, result.Records.Count + result.Quarantined.Count);
    }

    private static string Csv(params string[] rows) => string.Join("\n", [Header, .. rows]) + "\n";

    [Fact]
    public void Maps_a_simulator_export_into_canonical_lines()
    {
        var result = Parse(Csv(Row1, Row2));

        AssertNothingLost(result, 2);
        Assert.Empty(result.Quarantined);
        var (tomatoes, milk) = (result.Records[0], result.Records[1]);
        Assert.Equal("4087", tomatoes.Sku);
        Assert.Equal(2, tomatoes.Quantity);
        Assert.Equal(3.27m, tomatoes.UnitPrice);
        Assert.Null(tomatoes.CustomerId);
        // November in London is GMT, so local and UTC agree.
        Assert.Equal(new DateTimeOffset(2026, 11, 23, 7, 3, 0, TimeSpan.Zero), tomatoes.OccurredAtUtc);
        Assert.Equal("MILK, SEMI-SKIMMED 2L", milk.Description); // a comma inside quotes is data
        Assert.Equal("12345", milk.CustomerId);
        Assert.Equal((1, 2), (tomatoes.SourceRow, milk.SourceRow));
    }

    [Fact]
    public void Keeps_real_rows_that_look_wrong_but_are_valid()
    {
        // Each of these occurs in the real UCI export (rates in sim/profiles/online_retail_ii.profile.json).
        var result = Parse(Csv(
            "00132700003,4087,TOMATOES,-1,2026-11-23 08:00:00,3.27,12345,United Kingdom",   // a return
            "C00132700004,4087,TOMATOES,-2,2026-11-23 08:01:00,3.27,,United Kingdom",       // a cancellation
            "00132700005,4087,TOMATOES,1,2026-11-23 08:02:00,3.27,,United Kingdom",         // no loyalty card
            "00132700006,4087,,1,2026-11-23 08:03:00,3.27,12345,United Kingdom",            // blank description
            "00132700007,POST,POSTAGE,1,2026-11-23 08:04:00,18.00,12345,United Kingdom",    // a fee, not a product
            "00132700008,4087,TOMATOES,1,2026-11-23 08:05:00,0.00,12345,United Kingdom"));  // free item

        AssertNothingLost(result, 6);
        Assert.Empty(result.Quarantined);
        Assert.True(result.Records[1].IsCancellation);
        Assert.False(result.Records[0].IsCancellation);
    }

    [Fact]
    public void Quarantines_a_bad_row_and_keeps_the_rest()
    {
        const string badLine = "00132700009,4087,\"TOMATOES\",two,2026-11-23 08:00:00,3.27,,United Kingdom";
        var result = Parse(Csv(Row1, badLine, Row2));

        AssertNothingLost(result, 3);
        var bad = Assert.Single(result.Quarantined);
        Assert.Equal(2, bad.Row);
        Assert.Contains("'Quantity' value 'two' is not a whole number", bad.Reason, StringComparison.Ordinal);
        Assert.Equal(badLine, bad.Content); // exactly as the till wrote it, quotes and all
        Assert.Equal(2, result.Records.Count);
    }

    [Fact]
    public void Quarantines_the_cut_off_last_row_of_a_half_written_file()
    {
        var result = Parse($"{Header}\n{Row1}\n00132700003,4087,TOMA"); // the writer stopped mid-row

        AssertNothingLost(result, 2);
        var cut = Assert.Single(result.Quarantined);
        Assert.Contains("row has 3 fields; the header has 8", cut.Reason, StringComparison.Ordinal);
    }

    [Fact]
    public void Quarantines_a_row_cut_off_inside_a_quoted_field()
    {
        var result = Parse($"{Header}\n{Row1}\n00132700003,5012,\"MILK, SEMI");

        AssertNothingLost(result, 2);
        Assert.Single(result.Records);
        Assert.Equal("malformed quoting", Assert.Single(result.Quarantined).Reason);
    }

    /// <summary>
    /// Read as one stream, a quote opened in row 10 of 1,000 took rows 10–1,000 into one quarantined
    /// "row" (measured 2026-11-28, ADR 012). One line is one row, so it costs only its own.
    /// </summary>
    [Fact]
    public void A_quote_that_never_closes_costs_its_own_row_not_the_rows_after_it()
    {
        const string unclosed = "00132700003,5012,\"MILK SEMI-SKIMMED,1,2026-11-23 07:06:00,1.45,,United Kingdom";
        var result = Parse(Csv(Row1, unclosed, Row2, "00132700004,6020,BREAD,1,2026-11-23 07:09:00,1.10,,United Kingdom"));

        AssertNothingLost(result, 4);
        Assert.Equal([1, 3, 4], result.Records.Select(r => r.SourceRow));
        var bad = Assert.Single(result.Quarantined);
        Assert.Equal((2, "malformed quoting", unclosed), (bad.Row, bad.Reason, bad.Content));
    }

    [Fact]
    public void A_line_over_the_limit_is_quarantined_whole_and_not_read_as_a_row()
    {
        var huge = "00132700003,4087," + new string('X', CsvFile.MaxLineChars) + ",1,2026-11-23 08:00:00,3.27,,United Kingdom";
        var result = Parse(Csv(Row1, huge, Row2));

        AssertNothingLost(result, 3);
        var bad = Assert.Single(result.Quarantined);
        Assert.Equal((2, huge), (bad.Row, bad.Content)); // nothing cut: the outbox sends big content in parts
        Assert.Equal("line over 10,000 characters; not read as a row", bad.Reason);
    }

    [Fact]
    public void A_line_exactly_at_the_limit_is_still_a_row()
    {
        const string start = "00132700003,4087,", end = ",1,2026-11-23 08:00:00,3.27,,United Kingdom";
        var line = start + new string('X', CsvFile.MaxLineChars - start.Length - end.Length) + end;

        var result = Parse(Csv(line));

        Assert.Equal(CsvFile.MaxLineChars, line.Length);
        Assert.Empty(result.Quarantined);
        Assert.Single(result.Records);
    }

    [Fact]
    public void Rejects_the_whole_file_when_a_mapped_column_is_missing()
    {
        // The till was updated and now calls the price column UnitPrice.
        var renamed = Csv(Row1).Replace(",Price,", ",UnitPrice,", StringComparison.Ordinal);

        var result = Parse(renamed);

        Assert.True(result.FileRejected);
        Assert.Contains("column 'Price' (for UnitPrice) is not in the header", result.RejectedReason, StringComparison.Ordinal);
        Assert.Contains("UnitPrice", result.RejectedReason, StringComparison.Ordinal); // shows what the header does have
        Assert.Empty(result.Records); // never half a file of prices quietly missing
    }

    [Fact]
    public void A_renamed_column_is_fixed_by_configuration_not_code()
    {
        var renamed = Csv(Row1).Replace(",Price,", ",UnitPrice,", StringComparison.Ordinal);

        var result = Parse(renamed, new PosColumnMap { UnitPrice = "UnitPrice" });

        AssertNothingLost(result, 1);
        Assert.Equal(3.27m, Assert.Single(result.Records).UnitPrice);
    }

    [Theory]
    [InlineData("0", "3.27", "2026-11-23 08:00:00", "'Quantity' is zero")]
    [InlineData("1.5", "3.27", "2026-11-23 08:00:00", "is not a whole number")]
    [InlineData("1", "-3.27", "2026-11-23 08:00:00", "'Price' is negative")]
    [InlineData("1", "£3.27", "2026-11-23 08:00:00", "is not a number")]
    [InlineData("1", "3,27", "2026-11-23 08:00:00", "row has 9 fields")] // a European decimal comma splits the row
    [InlineData("1", "3.27", "23/11/2026 08:00", "is not in yyyy-MM-dd HH:mm:ss form")]
    [InlineData("1", "3.27", "2026-03-29 01:30:00", "daylight-saving gap")] // UK clocks jump 01:00 -> 02:00
    public void Quarantines_values_no_till_should_produce(string quantity, string price, string time, string reason)
    {
        var result = Parse(Csv(Row1, $"00132700010,4087,TOMATOES,{quantity},{time},{price},,United Kingdom"));

        AssertNothingLost(result, 2);
        Assert.Contains(reason, Assert.Single(result.Quarantined).Reason, StringComparison.Ordinal);
    }

    [Fact]
    public void Converts_british_summer_time_to_utc()
    {
        var line = Assert.Single(Parse(Csv(Row1.Replace("2026-11-23 07:03:00", "2026-07-01 12:00:00", StringComparison.Ordinal))).Records);

        Assert.Equal(new DateTimeOffset(2026, 7, 1, 11, 0, 0, TimeSpan.Zero), line.OccurredAtUtc);
    }

    [Fact]
    public void The_same_sale_gets_the_same_key_whatever_the_file_is_called()
    {
        // A resent or overlapping export must not turn into a second sale downstream.
        var first = Parse(Csv(Row1, Row2), file: "pos_0730.csv");
        var resent = Parse(Csv(Row1, Row2), file: "pos_0730_resend.csv");

        Assert.Equal(first.Records.Select(l => l.IdempotencyKey), resent.Records.Select(l => l.IdempotencyKey));
    }

    [Fact]
    public void Identical_rows_in_one_file_are_both_kept_with_different_keys()
    {
        // Two identical scans may be two real items; we cannot tell, so we keep both (UCI: 1.137% of rows).
        var result = Parse(Csv(Row1, Row1));

        AssertNothingLost(result, 2);
        Assert.NotEqual(result.Records[0].IdempotencyKey, result.Records[1].IdempotencyKey);
    }

    [Fact]
    public void The_key_changes_when_the_sale_changes_but_not_when_only_formatting_does()
    {
        string Key(string row) => Assert.Single(Parse(Csv(row)).Records).IdempotencyKey;

        Assert.NotEqual(Key(Row1), Key(Row1.Replace(",2,", ",3,", StringComparison.Ordinal)));      // quantity
        Assert.Equal(Key(Row1), Key(Row1.Replace(",3.27,", ",3.270,", StringComparison.Ordinal)));  // same price
        Assert.Equal(Key(Row1), Key(Row1.Replace("TOMATOES ON THE VINE 500G", "TOMATOES", StringComparison.Ordinal)));
        // Field boundaries count: invoice A1 + code 23 is not invoice A12 + code 3.
        Assert.NotEqual(
            Key("A1,23,X,1,2026-11-23 07:03:00,1.00,,UK"),
            Key("A12,3,X,1,2026-11-23 07:03:00,1.00,,UK"));
    }

    [Fact]
    public void A_bad_row_gets_the_same_quarantine_key_on_a_re_read_and_a_different_one_elsewhere()
    {
        const string Bad = "00132700009,4087,TOMATOES,two,2026-11-23 08:00:00,3.27,,United Kingdom";
        string Key(string text, string file = "pos_0730.csv") => Assert.Single(Parse(text, file: file).Quarantined).Key;

        // The file grew and was read again: same problem, same key, so the store keeps one copy.
        Assert.Equal(Key(Csv(Row1, Bad)), Key(Csv(Row1, Bad, Row2)));
        Assert.NotEqual(Key(Csv(Row1, Bad)), Key(Csv(Row1, Bad), file: "pos_0800.csv")); // another file
        Assert.NotEqual(Key(Csv(Row1, Bad)), Key(Csv(Row2, Row1, Bad)));                   // another row
        Assert.NotEqual(Key(Csv(Row1, Bad)), Key(Csv(Row1, Bad.Replace("two", "three", StringComparison.Ordinal))));
    }

    [Fact]
    public void Rejects_a_file_that_is_not_utf8()
    {
        // £ written by a Windows-1252 till is the single byte 0xA3, which is not valid UTF-8.
        var bytes = Encoding.ASCII.GetBytes(Csv("00132700011,4087,TOMATOES ?1,1,2026-11-23 08:00:00,3.27,,United Kingdom"));
        bytes[Array.IndexOf(bytes, (byte)'?')] = 0xA3;

        var result = Parse(bytes);

        Assert.True(result.FileRejected);
        Assert.Contains("not valid UTF-8", result.RejectedReason, StringComparison.Ordinal);
    }

    [Fact]
    public void Reads_a_file_saved_with_a_byte_order_mark()
    {
        byte[] bytes = [0xEF, 0xBB, 0xBF, .. Encoding.UTF8.GetBytes(Csv(Row1))]; // how Excel saves UTF-8

        var result = Parse(bytes);

        AssertNothingLost(result, 1);
        Assert.Equal("00132700001", Assert.Single(result.Records).Invoice);
    }

    [Theory]
    [InlineData("", "the file is empty")]
    [InlineData("Invoice,StockCode,Price,Price\n", "column 'Price' appears twice")]
    public void Rejects_a_file_it_cannot_map(string text, string reason)
    {
        var result = Parse(text);

        Assert.True(result.FileRejected);
        Assert.Contains(reason, result.RejectedReason, StringComparison.Ordinal);
    }

    /// <summary>
    /// The adversary: 1,067,371 real rows nobody designed for us. Skipped when the raw file is
    /// absent (it is git-ignored), so CI never depends on it.
    /// </summary>
    [Fact]
    public void Real_uci_export_every_row_is_accounted_for()
    {
        var root = RepoPaths.Root();
        var file = Path.Combine(root, "data", "raw", "online-retail-ii", "online_retail_II.cache.csv");
        if (!File.Exists(file)) Assert.Skip("raw UCI export not present (data/raw is git-ignored)");

        // The row count comes from the committed profile, measured independently by pandas.
        using var profile = JsonDocument.Parse(File.ReadAllText(
            Path.Combine(root, "sim", "profiles", "online_retail_ii.profile.json")));
        var expectedRows = profile.RootElement.GetProperty("structure").GetProperty("rows").GetInt32();

        using var stream = File.OpenRead(file);
        var result = PosCsvParser.Parse(stream, new PosColumnMap(), "UCI", Path.GetFileName(file), London);

        AssertNothingLost(result, expectedRows);
        // Only the 5 negative-price rows (bad-debt adjustments; counted independently with Python's
        // csv module) are untrustworthy. Returns, cancellations, blank customer IDs and quoted
        // descriptions are all real sales and must go through.
        Assert.Equal(5, result.Quarantined.Count);
        Assert.All(result.Quarantined, q => Assert.Equal("'Price' is negative", q.Reason));
        foreach (var group in result.Quarantined.GroupBy(q => q.Reason).OrderByDescending(g => g.Count()))
        {
            output.WriteLine($"{group.Count(),8:N0}  {group.Key}");
        }
        output.WriteLine($"{result.Records.Count,8:N0}  accepted");
    }
}
