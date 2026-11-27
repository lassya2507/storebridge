using System.Text;
using EdgeAgent.Csv;
using EdgeAgent.Sensors;

namespace EdgeAgent.Tests;

public sealed class SensorCsvParserTests(ITestOutputHelper output)
{
    private const string Header = "timestamp,store_id,asset_id,metric,value";
    private const string Row1 = "2026-11-23T00:00:00Z,STORE-001,COOLER-01,air_temperature_c,3.10";
    private const string Row2 = "2026-11-23T00:01:00Z,STORE-001,COOLER-01,air_temperature_c,3.62";

    private static CsvParseResult<SensorReading> Parse(string text, SensorColumnMap? map = null, string file = "cooler_test.csv")
    {
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(text));
        return SensorCsvParser.Parse(stream, map ?? new SensorColumnMap(), "STORE-001", file);
    }

    private static string Csv(params string[] rows) => string.Join("\n", [Header, .. rows]) + "\n";

    /// <summary>Never drop silently: every data row is either a reading or quarantined.</summary>
    private static void AssertNothingLost(CsvParseResult<SensorReading> result, int dataRows)
    {
        Assert.False(result.FileRejected, result.RejectedReason);
        Assert.Equal(dataRows, result.Records.Count + result.Quarantined.Count);
    }

    [Fact]
    public void Maps_a_simulator_export_into_canonical_readings()
    {
        var result = Parse(Csv(Row1, Row2));

        AssertNothingLost(result, 2);
        var first = result.Records[0];
        Assert.Equal(("STORE-001", "COOLER-01", "air_temperature_c", 3.10m), (first.StoreId, first.AssetId, first.Metric, first.Value));
        Assert.Equal(new DateTimeOffset(2026, 11, 23, 0, 0, 0, TimeSpan.Zero), first.OccurredAtUtc);
        Assert.Equal((1, 2), (result.Records[0].SourceRow, result.Records[1].SourceRow));
    }

    [Fact]
    public void An_extreme_value_is_an_incident_to_alert_on_not_bad_data()
    {
        // A failed cooler drifts toward the store's 22 °C; a freezer probe reads well below zero.
        var result = Parse(Csv(
            "2026-11-23T10:00:00Z,STORE-001,COOLER-01,air_temperature_c,22.40",
            "2026-11-23T10:01:00Z,STORE-001,FREEZER-01,air_temperature_c,-24.5"));

        AssertNothingLost(result, 2);
        Assert.Empty(result.Quarantined);
    }

    [Fact]
    public void A_time_with_an_offset_is_converted_to_utc()
    {
        var reading = Assert.Single(Parse(Csv("2026-07-01T12:00:00+01:00,STORE-001,COOLER-01,air_temperature_c,3.1")).Records);

        Assert.Equal(new DateTimeOffset(2026, 7, 1, 11, 0, 0, TimeSpan.Zero), reading.OccurredAtUtc);
        // Equality compares the instant, so 12:00+01:00 would pass the line above unconverted.
        Assert.Equal(TimeSpan.Zero, reading.OccurredAtUtc.Offset);
    }

    [Theory]
    [InlineData("2026-11-23T00:05:00Z,STORE-002,COOLER-01,air_temperature_c,3.1", "'store_id' is 'STORE-002', not this store (STORE-001)")]
    [InlineData("2026-11-23T00:05:00Z,STORE-001,,air_temperature_c,3.1", "'asset_id' is blank")]
    [InlineData("2026-11-23T00:05:00Z,STORE-001,COOLER-01,,3.1", "'metric' is blank")]
    [InlineData("2026-11-23T00:05:00,STORE-001,COOLER-01,air_temperature_c,3.1", "is not a time with a zone")] // no zone: which hour?
    [InlineData("23/11/2026 00:05,STORE-001,COOLER-01,air_temperature_c,3.1", "is not a time with a zone")]
    [InlineData("2026-11-23T00:05:00Z,STORE-001,COOLER-01,air_temperature_c,NaN", "'value' value 'NaN' is not a number")]
    [InlineData("2026-11-23T00:05:00Z,STORE-001,COOLER-01,air_temperature_c,", "'value' value '' is not a number")]
    [InlineData("2026-11-23T00:05:00Z,STORE-001,COOLER-01,air_temperature_c,warm", "is not a number")]
    [InlineData("2026-11-23T00:05:00Z,STORE-001,COOLER-01,air_temperature_c,3,1", "row has 6 fields; the header has 5")]
    public void Quarantines_what_cannot_be_trusted_as_a_reading(string bad, string reason)
    {
        var result = Parse(Csv(Row1, bad));

        AssertNothingLost(result, 2);
        Assert.Contains(reason, Assert.Single(result.Quarantined).Reason, StringComparison.Ordinal);
    }

    [Fact]
    public void An_exact_repeat_is_the_same_reading_with_the_same_key()
    {
        var result = Parse(Csv(Row1, Row1));

        AssertNothingLost(result, 2);
        Assert.Empty(result.Quarantined);
        Assert.Equal(result.Records[0].IdempotencyKey, result.Records[1].IdempotencyKey); // kept once downstream
    }

    [Fact]
    public void A_different_value_for_the_same_sensor_and_moment_is_a_conflict()
    {
        var result = Parse(Csv(Row1, Row1.Replace(",3.10", ",9.90", StringComparison.Ordinal)));

        AssertNothingLost(result, 2);
        var conflict = Assert.Single(result.Quarantined);
        Assert.Equal(2, conflict.Row);
        Assert.Contains("row 1 already has 3.1 for this sensor, metric and time", conflict.Reason, StringComparison.Ordinal);
    }

    [Fact]
    public void The_key_follows_the_reading_not_the_file()
    {
        string Key(string row, string file = "cooler_a.csv") => Assert.Single(Parse(Csv(row), file: file).Records).IdempotencyKey;

        Assert.Equal(Key(Row1), Key(Row1, file: "cooler_resent.csv"));                              // resent: same reading
        Assert.Equal(Key(Row1), Key(Row1.Replace(",3.10", ",3.1", StringComparison.Ordinal)));      // same number
        Assert.Equal(Key(Row1), Key(Row1.Replace("00:00:00Z", "01:00:00+01:00", StringComparison.Ordinal))); // same moment
        Assert.NotEqual(Key(Row1), Key(Row2));                                                       // another minute
        Assert.NotEqual(Key(Row1), Key(Row1.Replace(",3.10", ",3.11", StringComparison.Ordinal)));  // another value
        Assert.NotEqual(Key(Row1), Key(Row1.Replace("COOLER-01", "COOLER-02", StringComparison.Ordinal)));
    }

    [Fact]
    public void Rejects_the_whole_file_when_a_column_is_missing_and_configuration_fixes_it()
    {
        var renamed = Csv(Row1).Replace("asset_id", "device", StringComparison.Ordinal);

        var rejected = Parse(renamed);
        Assert.True(rejected.FileRejected);
        Assert.Contains("column 'asset_id' (for AssetId) is not in the header", rejected.RejectedReason, StringComparison.Ordinal);

        var fixedByConfig = Parse(renamed, new SensorColumnMap { AssetId = "device" });
        Assert.Equal("COOLER-01", Assert.Single(fixedByConfig.Records).AssetId);
    }

    /// <summary>Both simulated cooler files. Skipped when the simulator output is absent.</summary>
    [Fact]
    public void Simulated_cooler_files_are_read_with_nothing_quarantined()
    {
        var folder = Path.Combine(RepoPaths.Root(), "data", "out", "feeds", "2026-11-23", "STORE-001", "sensors");
        if (!Directory.Exists(folder)) Assert.Skip("no simulator output; run: python -m sim.run --seed 1 --date 2026-11-23");

        foreach (var file in Directory.GetFiles(folder, "*.csv").Order(StringComparer.Ordinal))
        {
            using var stream = File.OpenRead(file);
            var result = SensorCsvParser.Parse(stream, new SensorColumnMap(), "STORE-001", Path.GetFileName(file));
            var rows = File.ReadAllBytes(file).Count(b => b == (byte)'\n') - 1; // counted without the parser

            AssertNothingLost(result, rows);
            Assert.Empty(result.Quarantined);
            var warm = result.Records.Count(r => r.Value >= 5m);
            output.WriteLine($"{Path.GetFileName(file)}: {result.Records.Count:N0} readings, {warm} at or above 5 °C, max {result.Records.Max(r => r.Value)}");
        }
    }
}
