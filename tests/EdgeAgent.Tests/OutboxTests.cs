using System.Text;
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
        Assert.Equal(["key-A1", "key-A2", Bad.Key], events.Take(3).Select(e => e.Key));
        Assert.Equal(["PosLine", "PosLine", "Quarantined", Outbox.FileReceivedType], events.Select(e => e.Type));
        Assert.All(events, e => Assert.Equal(("POS", "pos_0730.csv"), (e.Connector, e.Source))); // the file name, not the agent's path
        var bad = JsonDocument.Parse(events[2].Payload).RootElement;
        Assert.Equal(Bad.Content, bad.GetProperty("Content").GetString()); // what the till wrote, for store IT to see
        Assert.Equal(Bad.Reason, bad.GetProperty("Reason").GetString());
        Assert.Equal("STORE-001", bad.GetProperty("StoreId").GetString());
        // That the file came, with counts: the cloud tells an export with no rows from one that never came (ADR 014).
        var came = JsonDocument.Parse(events[3].Payload).RootElement;
        Assert.Equal(("STORE-001", "pos_0730.csv", "Processed", 2, 1, 512L),
            (came.GetProperty("StoreId").GetString(), came.GetProperty("Source").GetString(), came.GetProperty("Outcome").GetString(),
             came.GetProperty("Lines").GetInt32(), came.GetProperty("Quarantined").GetInt32(), came.GetProperty("SizeBytes").GetInt64()));
        Assert.DoesNotContain("TOMATOES", events[3].Payload, StringComparison.Ordinal); // counts, never content
    }

    [Fact]
    public void A_file_with_no_rows_still_says_it_came()
    {
        Open().SaveFileRead("POS", Entry(), Read()); // a header-only export: nobody bought anything that half hour

        var came = Assert.Single(Events());
        Assert.Equal((Outbox.FileReceivedType, "pos_0730.csv"), (came.Type, came.Source));
        var data = JsonDocument.Parse(came.Payload).RootElement;
        Assert.Equal(("Processed", 0, 0), (data.GetProperty("Outcome").GetString(), data.GetProperty("Lines").GetInt32(), data.GetProperty("Quarantined").GetInt32()));
    }

    /// <summary>A file the agent could not open is tried again after each restart; the cloud hears of it once.</summary>
    [Fact]
    public void A_file_recorded_again_after_a_restart_is_announced_once_and_each_outcome_is_named()
    {
        var tooLarge = Entry(path: "/drop/pos_0800.csv", sha: null!) with { Outcome = FileOutcome.TooLarge, Stored = null };
        Open().SaveFileRead<PosLine>("POS", tooLarge, read: null);
        var outbox = Restart();
        outbox.SaveFileRead<PosLine>("POS", tooLarge with { RecordedAtUtc = _time.GetUtcNow().AddMinutes(5) }, read: null);
        outbox.SaveFileRead<PosLine>("POS", Entry(path: "/drop/pos_resent.csv") with { Outcome = FileOutcome.Duplicate, Stored = null }, read: null);

        var events = Events();
        Assert.Equal([("pos_0800.csv", "TooLarge"), ("pos_resent.csv", "Duplicate")],
            events.Select(e => (e.Source, JsonDocument.Parse(e.Payload).RootElement.GetProperty("Outcome").GetString())));
        Assert.Equal(3, outbox.LedgerEntries("POS").Count); // the ledger keeps every try
    }

    /// <summary>A file not read tells the cloud why (a renamed column, say), so its alert can; a file read sends counts only.</summary>
    [Fact]
    public void A_file_not_read_says_why_and_a_file_read_says_only_its_counts()
    {
        var outbox = Open();
        var reason = "column 'Price' (for UnitPrice) is not in the header. The header has: " + new string('x', 400);
        outbox.SaveFileRead<PosLine>("POS", Entry(path: "/drop/pos_0800.csv", sha: "bb22") with { Outcome = FileOutcome.Rejected, Detail = reason, Stored = null }, read: null);
        outbox.SaveFileRead("POS", Entry(), Read(Line("A1")));

        var detail = Events().Where(e => e.Type == Outbox.FileReceivedType)
            .ToDictionary(e => e.Source, e => JsonDocument.Parse(e.Payload).RootElement.GetProperty("Detail"));
        Assert.Equal(reason[..Outbox.DetailLimit], detail["pos_0800.csv"].GetString()); // cut, never the whole of a long reason
        Assert.Equal(JsonValueKind.Null, detail["pos_0730.csv"].ValueKind);
    }

    [Fact]
    public void A_key_already_stored_is_not_stored_again()
    {
        var outbox = Open();
        outbox.SaveFileRead("POS", Entry(), Read(Line("A1"), Line("A2")));

        outbox.SaveFileRead("POS", Entry(sha: "bb22"), Read(Line("A2"), Line("A3"))); // the file grew: its last row again, and a new one

        Assert.Equal(["key-A1", "key-A2", "key-A3"], Events().Where(e => e.Type == "PosLine").Select(e => e.Key));
        Assert.Equal(2, Events().Count(e => e.Type == Outbox.FileReceivedType)); // each read of the grown file is announced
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

    /// <summary>A store PC upgraded from item 4a's agent: the sending columns are added, and every event it held waits to be sent.</summary>
    [Fact]
    public void An_outbox_from_schema_version_1_is_upgraded_and_keeps_every_event()
    {
        using (var v1 = new SqliteConnection($"Data Source={Path.Combine(_state.FullName, Outbox.FileName)};Pooling=False"))
        {
            v1.Open();
            using var command = v1.CreateCommand();
            command.CommandText = """
                CREATE TABLE events (seq INTEGER PRIMARY KEY, key TEXT NOT NULL UNIQUE, connector TEXT NOT NULL, type TEXT NOT NULL,
                    source TEXT NOT NULL, payload TEXT NOT NULL, stored_at TEXT NOT NULL) STRICT;
                CREATE TABLE files (seq INTEGER PRIMARY KEY, connector TEXT NOT NULL, path TEXT NOT NULL, outcome TEXT NOT NULL, entry TEXT NOT NULL) STRICT;
                CREATE TABLE connector_state (connector TEXT PRIMARY KEY, state TEXT NOT NULL) STRICT;
                INSERT INTO events (key, connector, type, source, payload, stored_at)
                    VALUES ('key-old', 'POS', 'PosLine', 'pos_0730.csv', '{}', '2026-11-27T22:00:00.0000000+00:00');
                PRAGMA user_version = 1;
                """;
            command.ExecuteNonQuery();
        }

        var outbox = Open();

        Assert.Equal("key-old", Assert.Single(outbox.Unsent(10)).Key);
        Assert.Contains(_logger.Entries, e => e.Contains($"upgraded from schema version 1 to {Outbox.SchemaVersion}", StringComparison.Ordinal));
        outbox.SaveFileRead("POS", Entry(), Read(Line("A1"))); // and it takes new events as before
        Assert.Equal(3, outbox.Pending()); // the old one, A1, and that its file came
    }

    /// <summary>
    /// The database itself, not only the agent's code, keeps an event as it was stored: its key and
    /// content never change, and nothing Kafka has not acknowledged is deleted. Asked by another
    /// connection, as a bug or a stray script would.
    /// </summary>
    [Theory]
    [InlineData("seq = seq + 100")]
    [InlineData("key = 'forged'")]
    [InlineData("connector = 'Cooler'")]
    [InlineData("type = 'Shift'")]
    [InlineData("source = 'other.csv'")]
    [InlineData("payload = '{}'")]
    [InlineData("stored_at = '2026-01-01T00:00:00Z'")]
    [InlineData("trace = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'")]
    public void The_database_refuses_to_change_a_stored_events_key_or_content(string change)
    {
        Open().SaveFileRead("POS", Entry(), Read(Line("A1")));
        var before = Events();

        var e = Assert.Throws<SqliteException>(() => Run($"UPDATE events SET {change} WHERE key = 'key-A1'"));

        Assert.Contains("key and content never change once stored", e.Message, StringComparison.Ordinal);
        Assert.Equal(before, Events());
    }

    [Fact]
    public void The_database_refuses_to_delete_an_event_before_Kafka_has_it_and_marking_one_sent_still_works()
    {
        var outbox = Open();
        outbox.SaveFileRead("POS", Entry(), Read(Line("A1"), Line("A2")));
        outbox.RecordBatch([outbox.Unsent(1)[0].Seq], []); // A1 sent: sent_at is the one column that changes

        var e = Assert.Throws<SqliteException>(() => Run("DELETE FROM events WHERE key = 'key-A2'"));
        Assert.Contains("never deleted before Kafka has acknowledged it", e.Message, StringComparison.Ordinal);

        Run("DELETE FROM events WHERE key = 'key-A1'"); // sent: may go, once the outbox keeps a retention period
        Assert.Equal(["key-A2"], Events().Where(r => r.Type == "PosLine").Select(r => r.Key));
    }

    private void Run(string sql)
    {
        using var other = new SqliteConnection($"Data Source={Path.Combine(_state.FullName, Outbox.FileName)};Pooling=False");
        other.Open();
        using var command = other.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    [Fact]
    public void Unsent_events_come_oldest_first_and_once_sent_are_not_offered_again_even_after_a_restart()
    {
        var outbox = Open();
        outbox.SaveFileRead("POS", Entry(), Read(Line("A1"), Line("A2"), Line("A3")));

        var first = outbox.Unsent(2);
        outbox.RecordBatch([.. first.Select(e => e.Seq)], []);
        outbox = Restart();

        Assert.Equal(["key-A1", "key-A2"], first.Select(e => e.Key));
        Assert.Equal(["PosLine", Outbox.FileReceivedType], outbox.Unsent(10).Select(e => e.Type));
        Assert.Equal("key-A3", outbox.Unsent(10)[0].Key);
        Assert.Equal(2, outbox.Pending());
    }

    /// <summary>What the agent's status reports (ADR 018): one statement, so the three numbers agree.</summary>
    [Fact]
    public void Waiting_counts_the_unsent_and_the_dead_and_gives_the_oldest_unsent_time()
    {
        var outbox = Open();
        Assert.Equal(new Backlog(0, 0, null), outbox.Waiting());

        outbox.SaveFileRead("POS", Entry(), Read(Line("A1"), Line("A2"))); // 3 events: A1, A2, the file's FileReceived
        var all = outbox.Unsent(10);
        Assert.Equal(new Backlog(3, 0, all[0].StoredAt), outbox.Waiting());

        _time.Advance(TimeSpan.FromMinutes(5));
        outbox.RecordBatch([all[1].Seq], [new DeadLetter(all[0], "too big", 2_000_000)]); // A2 sent, A1 dead (and its notice added, 5 min later)
        Assert.Equal(new Backlog(2, 1, all[2].StoredAt), outbox.Waiting()); // the FileReceived and the dead letter's notice

        // The FileReceived sent, only the notice waits: the oldest time is of what still waits, never of
        // an event already sent or given up.
        var notice = outbox.Unsent(10).Single(e => e.Seq != all[2].Seq);
        outbox.RecordBatch([all[2].Seq], []);
        Assert.NotEqual(all[0].StoredAt, notice.StoredAt); // so the check below can tell the two apart
        Assert.Equal(new Backlog(1, 1, notice.StoredAt), outbox.Waiting());
    }

    /// <summary>The dead letter stays in the outbox with its reason; a notice without its content goes to the cloud.</summary>
    [Fact]
    public void A_dead_letter_is_never_offered_again_and_one_notice_goes_in_its_place()
    {
        var outbox = Open();
        outbox.SaveFileRead("POS", Entry(), Read(Line("A1"), Line("A2")));
        var dead = outbox.Unsent(1)[0];

        outbox.RecordBatch([], [new DeadLetter(dead, "1,200,000 bytes, over the 1,000,000-byte limit of one message", 1_200_000)]);

        var unsent = outbox.Unsent(10);
        Assert.Equal(("key-A2", Outbox.FileReceivedType), (unsent[0].Key, unsent[1].Type));
        var notice = unsent[2];
        Assert.Equal((Outbox.DeadLetteredType, "POS", "pos_0730.csv"), (notice.Type, notice.Connector, notice.Source));
        var about = JsonDocument.Parse(notice.Payload).RootElement;
        Assert.Equal(("key-A1", "PosLine", 1_200_000), (about.GetProperty("Key").GetString(), about.GetProperty("Type").GetString(), about.GetProperty("Bytes").GetInt32()));
        Assert.DoesNotContain("TOMATOES", notice.Payload, StringComparison.Ordinal); // never the content

        outbox.RecordBatch([], [new DeadLetter(notice, "refused too", 300)]);
        Assert.Equal(["PosLine", Outbox.FileReceivedType], outbox.Unsent(10).Select(e => e.Type)); // a notice gets no notice of its own
    }

    /// <summary>
    /// Nothing is cut (ADR 012). Every character here is one JSON writes as 6 bytes, the worst case,
    /// and a two-unit character sits on the first part's boundary.
    /// </summary>
    [Fact]
    public void Quarantined_content_too_big_for_one_message_is_stored_in_parts_that_join_back_exactly()
    {
        var content = new string('é', Outbox.MaxPartChars - 1) + "😀" + new string('é', Outbox.MaxPartChars * 3 / 2);
        var big = CsvFile.Quarantine("STORE-001", "pos_0730.csv", 2, content, "line over 10,000 characters; not read as a row");
        var read = new SourceRead<PosLine>("/drop/pos_0730.csv", [], [big], ResolvedCutOffRow: null);
        var outbox = Open();

        outbox.SaveFileRead("POS", Entry(), read);
        outbox.SaveFileRead("POS", Entry(sha: "bb22"), read); // the same row read again stores nothing new

        var events = Events().Where(e => e.Type == "Quarantined").ToList();
        var parts = events.Select(e => JsonDocument.Parse(e.Payload).RootElement).ToList();
        Assert.Equal([1, 2, 3], parts.Select(p => p.GetProperty("Part").GetInt32()));
        Assert.Equal(3, events.Select(e => e.Key).Distinct().Count());
        Assert.All(parts, p => Assert.Equal((3, big.Key), (p.GetProperty("Parts").GetInt32(), p.GetProperty("QuarantineKey").GetString())));
        Assert.All(events, e => Assert.InRange(Encoding.UTF8.GetByteCount(e.Payload), 0, 700_000)); // room for the envelope under 1,000,000
        Assert.StartsWith("😀", parts[1].GetProperty("Content").GetString(), StringComparison.Ordinal); // both halves together
        Assert.Equal(content, string.Concat(parts.Select(p => p.GetProperty("Content").GetString())));
        Assert.Equal(CsvFile.Sha256Hex(content), parts[2].GetProperty("ContentSha256").GetString());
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

        Assert.Equal(400, Events().Count(e => e.Type == "PosLine"));
        Assert.Equal(400, Events().Count(e => e.Type == Outbox.FileReceivedType)); // one per file
        Assert.Equal(400, outbox.LedgerEntries("POS").Count);
    }
}
