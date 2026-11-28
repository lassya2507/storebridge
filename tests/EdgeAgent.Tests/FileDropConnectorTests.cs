using EdgeAgent.FileDrop;
using EdgeAgent.Pos;
using EdgeAgent.Sensors;
using EdgeAgent.Storage;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

/// <summary>
/// The real scanner, ledger and parser on real files in temporary folders. The store and the clock
/// are fakes, except in the simulated-day tests, which save into the real outbox.
/// </summary>
public sealed class FileDropConnectorTests : IDisposable
{
    private const string Header = "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country";
    private const string Row1 = "00132700001,4087,TOMATOES ON THE VINE 500G,2,2026-11-23 07:03:00,3.27,,United Kingdom";
    private const string Row2 = "00132700002,5012,MILK,1,2026-11-23 07:05:00,1.45,12345,United Kingdom";

    private static readonly TimeSpan Settle = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan UnterminatedAfter = TimeSpan.FromSeconds(100);
    private static readonly TimeZoneInfo London = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");

    private readonly ITestOutputHelper _output;
    private readonly DirectoryInfo _drop = Directory.CreateTempSubdirectory("storebridge-drop-");
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-state-");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 24, 9, 0, 0, TimeSpan.Zero));
    private readonly FakeFileStore<PosLine> _store = new();
    private readonly ListLogger<FileDropConnector<PosLine>> _logger = new();
    private FileDropConnector<PosLine> _connector;

    public FileDropConnectorTests(ITestOutputHelper output)
    {
        _output = output;
        _connector = NewConnector(_drop.FullName);
    }

    public void Dispose()
    {
        _drop.Delete(recursive: true);
        _state.Delete(recursive: true);
    }

    /// <summary>A new connector over the same store is a restart: a fresh scanner, and the ledger rebuilt from the saved entries.</summary>
    private FileDropConnector<PosLine> NewConnector(string folder, IFileStore<PosLine>? store = null) => new(
        "POS", new DropFolderScanner(folder, "*.csv", 10_000_000, Settle, UnterminatedAfter, _time),
        store ?? _store, (csv, file) => PosCsvParser.Parse(csv, new PosColumnMap(), "STORE-001", file, London),
        "STORE-001", _time, _logger);

    private string Drop(string name, string text)
    {
        var path = Path.Combine(_drop.FullName, name);
        File.WriteAllText(path, text);
        return path;
    }

    private static string Csv(params string[] rows) => string.Join("\n", [Header, .. rows]) + "\n";

    /// <summary>Two passes one settle time apart: what it takes for a finished file to be read.</summary>
    private List<LedgerEntry> PollTwice()
    {
        var first = _connector.Poll();
        _time.Advance(Settle);
        return [.. first, .. _connector.Poll()];
    }

    [Fact]
    public void A_finished_file_is_read_once_and_then_left_alone()
    {
        Drop("pos_0730.csv", Csv(Row1, Row2));

        Assert.Equal(FileOutcome.Processed, Assert.Single(PollTwice()).Outcome);
        var stored = Assert.Single(_store.Stored);
        Assert.Equal(2, stored.Records.Count);
        Assert.Empty(stored.Quarantined);

        _time.Advance(Settle);
        Assert.Empty(_connector.Poll());
        Assert.Single(_store.Stored); // the ledger's cheap check: not read again
    }

    [Fact]
    public void A_half_written_file_is_not_read_until_the_till_finishes_it()
    {
        var path = Drop("pos_0730.csv", $"{Header}\n{Row1}\n00132700002,5012,MI"); // the till paused mid-row

        Assert.Empty(PollTwice()); // stable, but no newline at the end: still waiting
        Assert.Empty(_store.Stored);

        File.AppendAllText(path, "LK,1,2026-11-23 07:05:00,1.45,12345,United Kingdom\n");

        Assert.Equal(FileOutcome.Processed, Assert.Single(PollTwice()).Outcome);
        var stored = Assert.Single(_store.Stored);
        Assert.Equal(2, stored.Records.Count);
        Assert.Empty(stored.Quarantined); // the pause caused no false alarm
    }

    [Fact]
    public void A_file_left_cut_off_quarantines_only_its_unfinished_last_row()
    {
        // Cut inside the last field, so the row still has all 8 fields and would parse as "United Kin".
        Drop("pos_0730.csv", $"{Header}\n{Row1}\n00132700002,5012,MILK,1,2026-11-23 07:05:00,1.45,12345,United Kin");

        _connector.Poll();
        _time.Advance(UnterminatedAfter);
        Assert.Equal(FileOutcome.Processed, Assert.Single(_connector.Poll()).Outcome);

        var stored = Assert.Single(_store.Stored);
        Assert.Equal("00132700001", Assert.Single(stored.Records).Invoice); // the cut row is never accepted
        var cut = Assert.Single(stored.Quarantined);
        Assert.Equal(2, cut.Row);
        Assert.EndsWith("United Kin", cut.Content, StringComparison.Ordinal);
        Assert.Equal(FileDropConnector.UnterminatedReason, cut.Reason);
    }

    private const string CutRow2 = "00132700002,5012,MI";
    private const string RestOfRow2 = "LK,1,2026-11-23 07:05:00,1.45,12345,United Kingdom\n";

    /// <summary>The till pauses mid-row for longer than the wait, so the cut row is quarantined.</summary>
    private string DropAndReadCutOff()
    {
        var path = Drop("pos_0730.csv", $"{Header}\n{Row1}\n{CutRow2}");
        _connector.Poll();
        _time.Advance(UnterminatedAfter);
        _connector.Poll();
        var cut = Assert.Single(Assert.Single(_store.Stored).Quarantined);
        Assert.Equal((2, FileDropConnector.UnterminatedReason), (cut.Row, cut.Reason));
        return path;
    }

    [Fact]
    public void A_row_quarantined_as_cut_off_is_resolved_when_the_till_finishes_it()
    {
        var path = DropAndReadCutOff();
        Assert.Null(_store.Stored[0].ResolvedCutOffRow);

        File.AppendAllText(path, RestOfRow2); // the till woke up and finished the row
        var entry = Assert.Single(PollTwice());

        var reread = _store.Stored[1];
        Assert.Equal(2, reread.ResolvedCutOffRow);
        Assert.Equal(2, reread.Records.Count); // row 1 again (its key makes that harmless) and row 2
        Assert.Empty(reread.Quarantined);
        Assert.Contains("row 2 no longer cut off", entry.Detail, StringComparison.Ordinal);
    }

    [Fact]
    public void A_cut_off_row_is_still_resolved_after_a_restart()
    {
        var path = DropAndReadCutOff();
        _connector = NewConnector(_drop.FullName);

        File.AppendAllText(path, RestOfRow2);
        PollTwice();

        Assert.Equal(2, _store.Stored[1].ResolvedCutOffRow);
    }

    [Fact]
    public void A_different_export_reusing_the_name_does_not_resolve_the_old_cut_row()
    {
        var path = DropAndReadCutOff();

        File.WriteAllText(path, Csv(Row2, Row1)); // new content, same name, enough complete rows
        PollTwice();

        Assert.Null(_store.Stored[1].ResolvedCutOffRow);
    }

    [Fact]
    public void A_row_still_cut_off_is_not_resolved()
    {
        var path = DropAndReadCutOff();

        File.AppendAllText(path, "LK,1,2026-11"); // grew, but the row is still unfinished
        _connector.Poll();
        _time.Advance(UnterminatedAfter);
        _connector.Poll();

        var reread = _store.Stored[1];
        Assert.Null(reread.ResolvedCutOffRow);
        Assert.Equal(2, Assert.Single(reread.Quarantined).Row);
    }

    private const string Row3 = "00132700003,6020,BREAD,1,2026-11-23 07:09:00,1.10,,United Kingdom";
    private const string BadRow = "00132700009,4087,TOMATOES,two,2026-11-23 08:00:00,3.27,,United Kingdom";

    [Fact]
    public void A_grown_file_stores_its_new_rows_and_its_last_row_again_not_the_rest()
    {
        var path = Drop("pos_0730.csv", Csv(Row1, BadRow, Row2));
        PollTwice();

        File.AppendAllText(path, Row3 + "\n");
        var entry = Assert.Single(PollTwice());

        var grown = _store.Stored[1];
        Assert.Equal(new[] { 3, 4 }, grown.Records.Select(r => r.SourceRow)); // row 3 again, and the new row 4
        Assert.Empty(grown.Quarantined); // the bad row 2 is not reported a second time
        Assert.Equal(_store.Stored[0].Records[^1].IdempotencyKey, grown.Records[0].IdempotencyKey); // same key: harmless
        Assert.Equal("2 lines, 0 quarantined, 2 stored earlier", entry.Detail);
    }

    [Fact]
    public void A_file_rewritten_under_the_same_name_is_read_in_full()
    {
        var path = Drop("pos_0730.csv", Csv(Row1, Row2));
        PollTwice();

        File.WriteAllText(path, Csv(Row2, Row1, Row3)); // longer, but it does not start with the old bytes
        PollTwice();

        Assert.Equal(3, _store.Stored[1].Records.Count);
    }

    [Fact]
    public void The_last_row_is_read_again_because_bytes_appended_after_it_can_finish_it()
    {
        // A quoted description spanning two lines; the till paused after the first one.
        var path = Drop("pos_0730.csv", $"{Header}\n{Row1}\n00132700002,5012,\"MILK\n");
        PollTwice();
        var open = Assert.Single(_store.Stored[0].Quarantined);
        Assert.Equal((2, "malformed quoting"), (open.Row, open.Reason));

        File.AppendAllText(path, "SEMI-SKIMMED\",1,2026-11-23 07:05:00,1.45,12345,United Kingdom\n");
        PollTwice();

        Assert.Equal("MILK\nSEMI-SKIMMED", Assert.Single(_store.Stored[1].Records).Description);
    }

    [Fact]
    public void A_file_that_grows_after_a_restart_still_stores_only_its_new_rows()
    {
        var path = Drop("pos_0730.csv", Csv(Row1, Row2));
        PollTwice();
        _connector = NewConnector(_drop.FullName);

        File.AppendAllText(path, Row3 + "\n");
        PollTwice();

        Assert.Equal(new[] { 2, 3 }, _store.Stored[1].Records.Select(r => r.SourceRow));
    }

    /// <summary>
    /// A cooler log that gains one reading between passes, as a live sensor export does. Storing
    /// the whole file each time would store 1 + 2 + … + n readings: the square of the passes.
    /// </summary>
    [Fact]
    public void A_sensor_log_that_grows_all_day_stores_each_reading_at_most_twice()
    {
        const int passes = 60;
        var store = new FakeFileStore<SensorReading>();
        var connector = new FileDropConnector<SensorReading>(
            "Cooler", new DropFolderScanner(_drop.FullName, "*.csv", 10_000_000, Settle, UnterminatedAfter, _time),
            store, (csv, file) => SensorCsvParser.Parse(csv, new SensorColumnMap(), "STORE-001", file),
            "STORE-001", _time, _logger);
        var path = Drop("cooler_COOLER-01.csv", "timestamp,store_id,asset_id,metric,value\n");

        for (var minute = 0; minute < passes; minute++)
        {
            File.AppendAllText(path, $"2026-11-23T08:{minute:00}:00Z,STORE-001,COOLER-01,air_temperature_c,3.{minute % 10}\n");
            connector.Poll();
            _time.Advance(Settle);
            connector.Poll();
        }

        var stored = store.Stored.SelectMany(s => s.Records).ToList();
        Assert.Equal(passes, stored.Select(r => r.IdempotencyKey).Distinct().Count()); // every reading arrived
        Assert.Equal(2 * passes - 1, stored.Count); // each new reading, and the one before it again
        _output.WriteLine($"{passes} passes: {stored.Count} readings stored; whole-file reads would store {passes * (passes + 1) / 2}");
    }

    [Fact]
    public void A_duplicate_file_under_a_new_name_is_recorded_but_not_read_again()
    {
        Drop("pos_0730.csv", Csv(Row1, Row2));
        PollTwice();

        Drop("pos_0730_resend.csv", Csv(Row1, Row2));
        var duplicate = Assert.Single(PollTwice());

        Assert.Equal(FileOutcome.Duplicate, duplicate.Outcome);
        Assert.Contains("same bytes as pos_0730.csv", duplicate.Detail, StringComparison.Ordinal);
        Assert.Single(_store.Stored);
    }

    [Fact]
    public void A_bad_row_is_quarantined_and_the_rest_of_the_file_goes_through()
    {
        Drop("pos_0730.csv", Csv(Row1, "00132700009,4087,TOMATOES,two,2026-11-23 08:00:00,3.27,,United Kingdom", Row2));

        Assert.Equal("2 lines, 1 quarantined", Assert.Single(PollTwice()).Detail);
        var stored = Assert.Single(_store.Stored);
        Assert.Equal(2, stored.Records.Count);
        Assert.Contains("is not a whole number", Assert.Single(stored.Quarantined).Reason, StringComparison.Ordinal);
        // Row contents go to the quarantine store, never to the logs.
        Assert.DoesNotContain(_logger.Entries, e => e.Contains("00132700009", StringComparison.Ordinal));
    }

    [Fact]
    public void A_file_the_parser_rejects_is_recorded_with_its_reason_and_nothing_is_stored()
    {
        Drop("pos_0730.csv", Csv(Row1).Replace(",Price,", ",UnitPrice,", StringComparison.Ordinal));

        var entry = Assert.Single(PollTwice());

        Assert.Equal(FileOutcome.Rejected, entry.Outcome);
        Assert.Contains("column 'Price' (for UnitPrice) is not in the header", entry.Detail, StringComparison.Ordinal);
        Assert.Empty(_store.Stored);
    }

    [Fact]
    public void If_storing_fails_the_file_is_not_marked_done_and_is_read_on_the_next_pass()
    {
        Drop("pos_0730.csv", Csv(Row1, Row2));
        _connector.Poll();
        _time.Advance(Settle);

        _store.Fail = true; // e.g. the disk is full
        Assert.Throws<InvalidOperationException>(() => _connector.Poll());

        _store.Fail = false;
        Assert.Equal(FileOutcome.Processed, Assert.Single(_connector.Poll()).Outcome);
        Assert.Single(_store.Stored);
    }

    [Fact]
    public void After_a_restart_files_already_done_are_not_read_again()
    {
        Drop("pos_0730.csv", Csv(Row1, Row2));
        PollTwice();

        _connector = NewConnector(_drop.FullName); // a restart

        Assert.Empty(PollTwice());
        Assert.Single(_store.Stored);
    }

    [Fact]
    public void A_link_is_recorded_as_refused_once_not_on_every_pass()
    {
        var target = Path.Combine(_state.FullName, "incidents.csv");
        File.WriteAllText(target, Csv(Row1));
        File.CreateSymbolicLink(Path.Combine(_drop.FullName, "pos_0730.csv"), target);

        Assert.Equal(FileOutcome.Refused, Assert.Single(PollTwice()).Outcome);
        _time.Advance(Settle);
        Assert.Empty(_connector.Poll());

        Assert.Empty(_store.Stored);
        Assert.Single(_logger.Entries, e => e.Contains("Refused", StringComparison.Ordinal));
    }

    /// <summary>
    /// A whole simulated store-day through the real connector into the real outbox. Counted in the
    /// outbox, so two different rows given one key would show as a row missing. Skipped when the
    /// simulator output is absent (data/out is git-ignored); CI generates it first.
    /// </summary>
    [Fact]
    public void A_simulated_store_day_is_read_with_every_row_accounted_for()
    {
        var pos = Path.Combine(RepoPaths.Root(), "data", "out", "feeds", "2026-11-23", "STORE-001", "pos");
        if (!Directory.Exists(pos)) Assert.Skip("no simulator output; run: python -m sim.run --seed 1 --date 2026-11-23");

        // Counted without the CSV parser: newline-terminated lines minus the header, per file.
        var files = Directory.GetFiles(pos, "*.csv");
        var expectedRows = files.Sum(f => File.ReadAllBytes(f).Count(b => b == (byte)'\n') - 1);
        using var outbox = new Outbox(_state.FullName, "STORE-001", _time, new ListLogger<Outbox>());
        _connector = NewConnector(pos, new OutboxFileStore<PosLine>(outbox, "POS"));

        var entries = PollTwice();

        Assert.Equal(files.Length, entries.Count);
        Assert.All(entries, e => Assert.Equal(FileOutcome.Processed, e.Outcome));
        var events = OutboxDb.Events(_state.FullName);
        var lines = events.Count(e => e.Type == nameof(PosLine));
        var quarantined = events.Count(e => e.Type == "Quarantined");
        Assert.Equal(expectedRows, lines + quarantined);
        _output.WriteLine($"{files.Length} files, {expectedRows:N0} rows: {lines:N0} lines, {quarantined:N0} quarantined");
    }

    /// <summary>The same connector, given the sensor parser, on the simulated cooler files.</summary>
    [Fact]
    public void A_simulated_day_of_cooler_readings_is_read_with_every_row_accounted_for()
    {
        var folder = Path.Combine(RepoPaths.Root(), "data", "out", "feeds", "2026-11-23", "STORE-001", "sensors");
        if (!Directory.Exists(folder)) Assert.Skip("no simulator output; run: python -m sim.run --seed 1 --date 2026-11-23");

        var files = Directory.GetFiles(folder, "*.csv");
        var expectedRows = files.Sum(f => File.ReadAllBytes(f).Count(b => b == (byte)'\n') - 1);
        using var outbox = new Outbox(_state.FullName, "STORE-001", _time, new ListLogger<Outbox>());
        var connector = new FileDropConnector<SensorReading>(
            "Cooler", new DropFolderScanner(folder, "*.csv", 10_000_000, Settle, UnterminatedAfter, _time),
            new OutboxFileStore<SensorReading>(outbox, "Cooler"),
            (csv, file) => SensorCsvParser.Parse(csv, new SensorColumnMap(), "STORE-001", file), "STORE-001", _time, _logger);

        connector.Poll();
        _time.Advance(Settle);
        var entries = connector.Poll();

        Assert.Equal(files.Length, entries.Count);
        Assert.All(entries, e => Assert.Equal(FileOutcome.Processed, e.Outcome));
        var events = OutboxDb.Events(_state.FullName);
        var readings = events.Count(e => e.Type == nameof(SensorReading));
        var quarantined = events.Count(e => e.Type == "Quarantined");
        Assert.Equal(expectedRows, readings + quarantined);
        Assert.Equal(0, quarantined); // the simulator writes clean readings; a quarantined one is a parser bug
        _output.WriteLine($"{files.Length} files, {expectedRows:N0} rows: {readings:N0} readings, {quarantined:N0} quarantined");
    }
}
