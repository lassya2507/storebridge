using System.Text.Json;
using EdgeAgent.Csv;
using EdgeAgent.FileDrop;
using EdgeAgent.Pos;
using EdgeAgent.Scheduling;
using EdgeAgent.Storage;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

/// <summary>The real outbox: a SQLite file in a temporary folder. A restart means dispose and open again.</summary>
public sealed class OutboxTests : IDisposable
{
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-outbox-");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 24, 9, 0, 0, TimeSpan.Zero));
    private readonly ListLogger<Outbox> _logger = new();
    private Outbox? _outbox;

    public void Dispose()
    {
        _outbox?.Dispose();
        _state.Delete(recursive: true);
    }

    private Outbox Open() => _outbox = new Outbox(_state.FullName, "STORE-001", _time, _logger);

    private Outbox Restart()
    {
        _outbox?.Dispose();
        return Open();
    }

    private List<OutboxDb.EventRow> Events() => OutboxDb.Events(_state.FullName);

    private static PosLine Line(string invoice, int row = 1) => new(
        $"key-{invoice}", "STORE-001", invoice, "4087", "TOMATOES", 1, 3.27m,
        new DateTimeOffset(2026, 11, 23, 7, 3, 0, TimeSpan.Zero), null, "United Kingdom", "pos_0730.csv", row);

    private static readonly QuarantinedRow Bad =
        CsvFile.Quarantine("STORE-001", "pos_0730.csv", 2, "00132700009,4087,TOMATOES,two", "'Quantity' value 'two' is not a whole number");

    private static LedgerEntry Entry(string path = "/drop/pos_0730.csv", string sha = "aa11") => new(
        path, 512, new DateTime(2026, 11, 23, 7, 30, 5, DateTimeKind.Utc), sha, FileOutcome.Processed,
        "2 lines, 1 quarantined", new DateTimeOffset(2026, 11, 24, 9, 0, 0, TimeSpan.Zero), new StoredPrefix(512, 3, sha));

    private static SourceRead<PosLine> Read(params PosLine[] lines) => new("/drop/pos_0730.csv", lines, [], ResolvedCutOffRow: null);

    private static Shift Shift(string id) => new(
        $"key-{id}", "STORE-001", id, "EMP-001", "cashier", new DateTimeOffset(2026, 11, 23, 14, 0, 0, TimeSpan.Zero),
        new DateTimeOffset(2026, 11, 23, 22, 0, 0, TimeSpan.Zero), "scheduled", new DateTimeOffset(2026, 11, 23, 9, 0, 0, TimeSpan.Zero));

    private static SourceRead<Shift> Page(params Shift[] shifts) => new(SchedulingConnector.Source, shifts, [], ResolvedCutOffRow: null);

    [Fact]
    public void A_file_read_is_saved_with_its_ledger_entry_and_both_survive_a_restart()
    {
        Open().SaveFileRead("POS", Entry(), new SourceRead<PosLine>("/drop/pos_0730.csv", [Line("A1"), Line("A2", row: 3)], [Bad], null));

        var outbox = Restart();

        Assert.Equal(Entry(), Assert.Single(outbox.LedgerEntries("POS"))); // every field comes back
        Assert.Empty(outbox.LedgerEntries("Cooler"));
        var events = Events();
        Assert.Equal(["key-A1", "key-A2", Bad.Key], events.Select(e => e.Key));
        Assert.Equal(["PosLine", "PosLine", "Quarantined"], events.Select(e => e.Type));
        Assert.All(events, e => Assert.Equal(("POS", "pos_0730.csv"), (e.Connector, e.Source))); // the file name, not the agent's path
        var bad = JsonDocument.Parse(events[2].Payload).RootElement;
        Assert.Equal(Bad.Content, bad.GetProperty("Content").GetString()); // what the till wrote, for store IT to see
        Assert.Equal(Bad.Reason, bad.GetProperty("Reason").GetString());
        Assert.Equal("STORE-001", bad.GetProperty("StoreId").GetString());
    }

    [Fact]
    public void A_key_already_stored_is_not_stored_again()
    {
        var outbox = Open();
        outbox.SaveFileRead("POS", Entry(), Read(Line("A1"), Line("A2")));

        outbox.SaveFileRead("POS", Entry(sha: "bb22"), Read(Line("A2"), Line("A3"))); // the file grew: its last row again, and a new one

        Assert.Equal(["key-A1", "key-A2", "key-A3"], Events().Select(e => e.Key));
        Assert.Equal(2, outbox.LedgerEntries("POS").Count); // the ledger keeps both reads
    }

    /// <summary>
    /// The point of one transaction per read. An entry the database refuses (it has no path) stands
    /// in for any failure part-way through: a full disk, an I/O error, the power going.
    /// </summary>
    [Fact]
    public void If_the_ledger_entry_cannot_be_saved_the_files_events_are_not_saved_either()
    {
        var outbox = Open();

        Assert.Throws<InvalidOperationException>(() => outbox.SaveFileRead("POS", Entry(path: null!), Read(Line("A1"))));

        Assert.Empty(Events());
        Assert.Empty(outbox.LedgerEntries("POS"));
    }

    [Fact]
    public void If_the_sync_state_cannot_be_saved_the_pages_shifts_are_not_saved_either()
    {
        var outbox = Open();

        Assert.Throws<InvalidOperationException>(() => outbox.SaveSync("Scheduling", state: null!, Page(Shift("SH-001"))));

        Assert.Empty(Events());
        Assert.Null(outbox.LoadState("Scheduling"));
    }

    [Fact]
    public void The_sync_state_is_replaced_by_each_save_and_survives_a_restart()
    {
        var outbox = Open();
        outbox.SaveSync<Shift>("Scheduling", """{"Watermark":"first"}""", page: null);
        outbox.SaveSync("Scheduling", """{"Watermark":"second"}""", Page(Shift("SH-001")));

        outbox = Restart();

        Assert.Equal("""{"Watermark":"second"}""", outbox.LoadState("Scheduling"));
        Assert.Null(outbox.LoadState("Other"));
        Assert.Equal(["Shift"], Events().Select(e => e.Type));
    }

    /// <summary>
    /// A till that reuses its file names (pos_0730.csv every day) can cut the same row of two
    /// different exports. The second resolution is new, not a repeat of the first.
    /// </summary>
    [Fact]
    public void A_resolved_cut_off_row_is_one_event_per_export_that_resolved_it()
    {
        var outbox = Open();
        var resolving = new SourceRead<PosLine>("/drop/pos_0730.csv", [Line("A2", row: 2)], [], ResolvedCutOffRow: 2);

        outbox.SaveFileRead("POS", Entry(sha: "bb22"), resolving);
        outbox.SaveFileRead("POS", Entry(sha: "bb22"), resolving);                 // the same read again: a repeat
        outbox.SaveFileRead("POS", Entry(sha: "cc33"), resolving with { Records = [] }); // a later export, same name, same row

        var resolved = Events().Where(e => e.Type == "Resolved").ToList();
        Assert.Equal(2, resolved.Count);
        var first = JsonDocument.Parse(resolved[0].Payload).RootElement;
        Assert.Equal(("pos_0730.csv", 2), (first.GetProperty("Source").GetString(), first.GetProperty("Row").GetInt32()));
        Assert.Equal(FileDropConnector.UnterminatedReason, first.GetProperty("Reason").GetString());
    }

    /// <summary>Read back from SQLite after it applied them, not the values the agent asked for.</summary>
    [Fact]
    public void Commits_are_durable_across_a_power_cut_and_the_startup_log_says_so()
    {
        Open();

        var started = Assert.Single(_logger.Entries);
        Assert.Contains("journal wal, synchronous FULL", started, StringComparison.Ordinal);
        Assert.Contains("(Fixed)", started, StringComparison.Ordinal); // the real check: a temp folder is on a local disk
    }

    /// <summary>
    /// SQLite needs a local disk. Anything the operating system does not call one is refused
    /// before the agent writes a byte: no lock file, no database.
    /// </summary>
    [Theory]
    [InlineData("nfs4", DriveType.Network)]       // a network share: locking unreliable, the database corruptible
    [InlineData("tmpfs", DriveType.Ram)]          // memory: the outbox gone after a restart
    [InlineData("fuse.sshfs", DriveType.Unknown)] // a network filesystem .NET does not recognise
    [InlineData("vfat", DriveType.Removable)]     // a USB stick, which can be pulled out
    public void A_state_folder_not_on_a_local_disk_is_refused_before_anything_is_written(string format, DriveType kind)
    {
        var refused = Assert.Throws<InvalidOperationException>(
            () => new Outbox(_state.FullName, "STORE-001", _time, _logger, _ => (format, kind)));

        Assert.Contains($"is on {format} ({kind})", refused.Message, StringComparison.Ordinal);
        Assert.Empty(_state.EnumerateFileSystemInfos());
    }

    /// <summary>
    /// The real check on a real filesystem in memory: /dev is devfs on macOS and devtmpfs on Linux.
    /// Refused before any write, which would fail there anyway.
    /// </summary>
    [Fact]
    public void A_folder_on_a_memory_filesystem_is_refused_by_the_real_check()
    {
        if (OperatingSystem.IsWindows()) Assert.Skip("/dev is a Unix folder");

        var refused = Assert.Throws<InvalidOperationException>(() => new Outbox("/dev", "STORE-001", _time, _logger));

        Assert.Contains("(Ram)", refused.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void A_second_agent_cannot_open_the_same_outbox()
    {
        Open();

        Assert.Throws<IOException>(() => new Outbox(_state.FullName, "STORE-001", _time, _logger));
    }

    [Fact]
    public void An_outbox_written_by_a_newer_agent_is_refused()
    {
        Open().Dispose();
        using (var newer = new SqliteConnection($"Data Source={Path.Combine(_state.FullName, Outbox.FileName)};Pooling=False"))
        {
            newer.Open();
            using var command = newer.CreateCommand();
            command.CommandText = $"PRAGMA user_version = {Outbox.SchemaVersion + 1}";
            command.ExecuteNonQuery();
        }

        var e = Assert.Throws<InvalidOperationException>(Open);
        Assert.Contains("written by a newer agent", e.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The connectors save from different threads: the file feeds on the Worker's, the API on the
    /// thread its answer arrived on. One connection may only be used by one thread at a time.
    /// </summary>
    [Fact]
    public void Saves_from_several_threads_at_once_all_arrive()
    {
        var outbox = Open();

        Parallel.For(0, 8, thread =>
        {
            for (var n = 0; n < 50; n++)
            {
                outbox.SaveFileRead("POS", Entry(path: $"/drop/pos_{thread}_{n}.csv"), Read(Line($"T{thread}-{n}")));
            }
        });

        Assert.Equal(400, Events().Count);
        Assert.Equal(400, outbox.LedgerEntries("POS").Count);
    }
}
