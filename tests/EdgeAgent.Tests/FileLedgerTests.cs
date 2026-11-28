using EdgeAgent.FileDrop;

namespace EdgeAgent.Tests;

/// <summary>
/// The ledger's memory. A restart is a new ledger built from the saved entries, as the connector
/// builds it from the outbox; that the outbox keeps them is tested in <see cref="OutboxTests"/>.
/// </summary>
public sealed class FileLedgerTests
{
    private static readonly DateTime Written = new(2026, 11, 23, 7, 30, 5, DateTimeKind.Utc);
    private const string Fingerprint = "aa11";

    private static ScannedFile Scanned(string path = "/drop/pos_0730.csv", long size = 512, DateTime? written = null) =>
        new(path, size, written ?? Written, Readiness.Ready);

    private static LedgerEntry Entry(
        FileOutcome outcome = FileOutcome.Processed, string path = "/drop/pos_0730.csv", string? sha = Fingerprint) =>
        new(path, 512, Written, sha, outcome, Detail: null, RecordedAtUtc: DateTimeOffset.UnixEpoch);

    private static FileLedger With(params LedgerEntry[] saved) => new(saved);

    [Fact]
    public void A_file_is_known_only_while_its_path_size_and_time_all_match()
    {
        var ledger = With();
        ledger.Add(Entry());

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
        Assert.True(With(Entry(outcome)).IsKnown(Scanned()));
    }

    [Theory]
    [InlineData(FileOutcome.Rejected)] // e.g. store IT fixed the column map and restarted
    [InlineData(FileOutcome.TooLarge)] // the size limit was raised
    [InlineData(FileOutcome.Refused)]  // permissions were fixed
    [InlineData(FileOutcome.Empty)]
    public void Other_outcomes_hold_for_this_run_and_are_retried_after_a_restart(FileOutcome outcome)
    {
        var ledger = With();
        ledger.Add(Entry(outcome, sha: null));
        Assert.True(ledger.IsKnown(Scanned())); // not retried on every scan

        Assert.False(With(Entry(outcome, sha: null)).IsKnown(Scanned()));
    }

    [Fact]
    public void The_same_bytes_under_another_name_are_found_by_fingerprint_after_a_restart()
    {
        var reopened = With(Entry());

        Assert.Equal("/drop/pos_0730.csv", reopened.FindProcessed(Fingerprint)?.Path);
        Assert.Null(reopened.FindProcessed("bb22"));
    }

    [Fact]
    public void A_rejected_file_is_never_a_fingerprint_match()
    {
        var ledger = With();
        ledger.Add(Entry(FileOutcome.Rejected));

        // A copy resent after the column map was fixed must be read, not skipped as a duplicate.
        Assert.Null(ledger.FindProcessed(Fingerprint));
    }

    [Fact]
    public void The_latest_entry_for_a_path_wins_after_a_restart()
    {
        var grown = Entry(sha: "bb22") with { SizeBytes = 600 };

        var reopened = With(Entry(), grown);

        Assert.Equal(grown, reopened.LastFor("/drop/pos_0730.csv"));
        Assert.True(reopened.IsKnown(Scanned(size: 600)));
        Assert.False(reopened.IsKnown(Scanned()));
    }
}
