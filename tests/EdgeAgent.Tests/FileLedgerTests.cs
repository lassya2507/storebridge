using EdgeAgent.FileDrop;

namespace EdgeAgent.Tests;

/// <summary>A real ledger file in a temporary folder. "Restart" means dispose and open again.</summary>
public sealed class FileLedgerTests : IDisposable
{
    private static readonly DateTime Written = new(2026, 11, 23, 7, 30, 5, DateTimeKind.Utc);
    private const string Fingerprint = "aa11";

    private readonly DirectoryInfo _dir = Directory.CreateTempSubdirectory("storebridge-ledger-");
    private string LedgerPath => Path.Combine(_dir.FullName, "ledger.jsonl");

    public void Dispose() => _dir.Delete(recursive: true);

    private static ScannedFile Scanned(string path = "/drop/pos_0730.csv", long size = 512, DateTime? written = null) =>
        new(path, size, written ?? Written, Readiness.Ready);

    private static LedgerEntry Entry(
        FileOutcome outcome = FileOutcome.Processed, string path = "/drop/pos_0730.csv", string? sha = Fingerprint) =>
        new(path, 512, Written, sha, outcome, Detail: null, RecordedAtUtc: DateTimeOffset.UnixEpoch);

    [Fact]
    public void A_file_is_known_only_while_its_path_size_and_time_all_match()
    {
        using var ledger = new FileLedger(LedgerPath);
        ledger.Record(Entry());

        Assert.True(ledger.IsKnown(Scanned()));
        Assert.False(ledger.IsKnown(Scanned(size: 600)));                       // the till appended rows
        Assert.False(ledger.IsKnown(Scanned(written: Written.AddSeconds(1))));  // rewritten, same size
        Assert.False(ledger.IsKnown(Scanned(path: "/drop/pos_0800.csv")));
    }

    [Theory]
    [InlineData(FileOutcome.Processed)]
    [InlineData(FileOutcome.Duplicate)]
    public void Final_outcomes_survive_a_restart(FileOutcome outcome)
    {
        using (var ledger = new FileLedger(LedgerPath))
        {
            ledger.Record(Entry(outcome));
        }

        using var reopened = new FileLedger(LedgerPath);
        Assert.True(reopened.IsKnown(Scanned()));
        Assert.Equal(0, reopened.UnreadableLines);
    }

    [Theory]
    [InlineData(FileOutcome.Rejected)] // e.g. store IT fixed the column map and restarted
    [InlineData(FileOutcome.TooLarge)] // the size limit was raised
    [InlineData(FileOutcome.Refused)]  // permissions were fixed
    [InlineData(FileOutcome.Empty)]
    public void Other_outcomes_hold_for_this_run_and_are_retried_after_a_restart(FileOutcome outcome)
    {
        using (var ledger = new FileLedger(LedgerPath))
        {
            ledger.Record(Entry(outcome, sha: null));
            Assert.True(ledger.IsKnown(Scanned())); // not retried on every scan
        }

        using var reopened = new FileLedger(LedgerPath);
        Assert.False(reopened.IsKnown(Scanned()));
    }

    [Fact]
    public void The_same_bytes_under_another_name_are_found_by_fingerprint_after_a_restart()
    {
        using (var ledger = new FileLedger(LedgerPath))
        {
            ledger.Record(Entry());
        }

        using var reopened = new FileLedger(LedgerPath);
        Assert.Equal("/drop/pos_0730.csv", reopened.FindProcessed(Fingerprint)?.Path);
        Assert.Null(reopened.FindProcessed("bb22"));
    }

    [Fact]
    public void A_rejected_file_is_never_a_fingerprint_match()
    {
        using var ledger = new FileLedger(LedgerPath);
        ledger.Record(Entry(FileOutcome.Rejected));

        // A copy resent after the column map was fixed must be read, not skipped as a duplicate.
        Assert.Null(ledger.FindProcessed(Fingerprint));
    }

    [Fact]
    public void A_write_torn_by_a_crash_is_cut_off_and_the_next_entry_still_reads_back()
    {
        using (var ledger = new FileLedger(LedgerPath))
        {
            ledger.Record(Entry());
        }
        File.AppendAllText(LedgerPath, "{\"Path\":\"/drop/pos_08"); // the agent died mid-write

        using (var reopened = new FileLedger(LedgerPath))
        {
            Assert.Equal(1, reopened.UnreadableLines);
            Assert.True(reopened.IsKnown(Scanned()));
            reopened.Record(Entry(path: "/drop/pos_0800.csv", sha: "cc33"));
        }

        using var again = new FileLedger(LedgerPath);
        Assert.Equal(0, again.UnreadableLines);
        Assert.True(again.IsKnown(Scanned(path: "/drop/pos_0800.csv")));
    }

    [Fact]
    public void An_unreadable_line_is_skipped_and_counted_and_its_neighbours_still_load()
    {
        using (var ledger = new FileLedger(LedgerPath))
        {
            ledger.Record(Entry());
        }
        File.AppendAllText(LedgerPath, "not json at all\n{}\n");
        using (var ledger = new FileLedger(LedgerPath))
        {
            ledger.Record(Entry(path: "/drop/pos_0800.csv", sha: "cc33"));
        }

        using var reopened = new FileLedger(LedgerPath);
        Assert.Equal(2, reopened.UnreadableLines); // the junk line and the entry with no path
        Assert.True(reopened.IsKnown(Scanned()));
        Assert.True(reopened.IsKnown(Scanned(path: "/drop/pos_0800.csv")));
    }

    [Fact]
    public void A_second_agent_cannot_open_the_same_ledger()
    {
        using var first = new FileLedger(LedgerPath);

        Assert.Throws<IOException>(() => new FileLedger(LedgerPath));
    }
}
