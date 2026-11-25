using EdgeAgent.FileDrop;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

/// <summary>
/// Real files in a temporary folder, a fake clock for "now". Nothing sleeps.
/// IDisposable is how xUnit cleans up after each test; Python equivalent: a pytest fixture with
/// a teardown after `yield`, like tmp_path.
/// </summary>
public sealed class DropFolderScannerTests : IDisposable
{
    private const long MaxBytes = 100;
    private static readonly TimeSpan Settle = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan UnterminatedAfter = TimeSpan.FromSeconds(100);

    private readonly DirectoryInfo _dir = Directory.CreateTempSubdirectory("storebridge-drop-");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 24, 9, 0, 0, TimeSpan.Zero));
    private readonly DropFolderScanner _scanner;

    public DropFolderScannerTests() =>
        _scanner = new DropFolderScanner(_dir.FullName, "*.csv", MaxBytes, Settle, UnterminatedAfter, _time);

    public void Dispose() => _dir.Delete(recursive: true);

    private string Write(string name, string text)
    {
        var path = Path.Combine(_dir.FullName, name);
        File.WriteAllText(path, text);
        return path;
    }

    private Readiness ScanOne() => Assert.Single(_scanner.Scan()).Readiness;

    [Fact]
    public void A_file_unchanged_for_the_settle_time_is_ready()
    {
        Write("pos_0730.csv", "header\nrow\n");

        Assert.Equal(Readiness.NotReady, ScanOne()); // first sighting
        _time.Advance(Settle);
        Assert.Equal(Readiness.Ready, ScanOne());
    }

    [Fact]
    public void A_file_seen_once_is_not_ready_however_old_it_looks()
    {
        var path = Write("pos_0730.csv", "header\nrow\n");
        File.SetLastWriteTimeUtc(path, new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc)); // the till's clock says "ages ago"
        _time.Advance(TimeSpan.FromHours(1));

        Assert.Equal(Readiness.NotReady, ScanOne());
    }

    [Fact]
    public void Two_quick_scans_are_not_enough()
    {
        Write("pos_0730.csv", "header\nrow\n");

        _scanner.Scan();
        _time.Advance(Settle - TimeSpan.FromSeconds(1));

        Assert.Equal(Readiness.NotReady, ScanOne());
    }

    [Fact]
    public void A_half_written_file_that_is_still_growing_is_not_ready()
    {
        var path = Write("pos_0730.csv", "header\nrow 1\n");
        _scanner.Scan();
        _time.Advance(Settle);

        File.AppendAllText(path, "row 2\n"); // the till is still writing

        Assert.Equal(Readiness.NotReady, ScanOne()); // the settle clock restarts at the change
        _time.Advance(Settle - TimeSpan.FromSeconds(1));
        Assert.Equal(Readiness.NotReady, ScanOne());
        _time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(Readiness.Ready, ScanOne());
    }

    [Fact]
    public void A_rewrite_to_the_same_size_is_seen_as_a_change()
    {
        var path = Write("pos_0730.csv", "header\nAAA\n");
        var firstWrite = File.GetLastWriteTimeUtc(path);
        _scanner.Scan();
        _time.Advance(Settle);

        File.WriteAllText(path, "header\nBBB\n"); // same length, different content
        File.SetLastWriteTimeUtc(path, firstWrite.AddSeconds(5));

        Assert.Equal(Readiness.NotReady, ScanOne());
    }

    [Fact]
    public void A_ready_file_that_changes_goes_back_to_not_ready()
    {
        var path = Write("pos_0730.csv", "header\nrow 1\n");
        _scanner.Scan();
        _time.Advance(Settle);
        Assert.Equal(Readiness.Ready, ScanOne());

        File.AppendAllText(path, "row 2\n"); // a till that appends to an export it already closed

        Assert.Equal(Readiness.NotReady, ScanOne());
    }

    [Theory]
    [InlineData(MaxBytes, Readiness.NotReady)]   // exactly at the limit is allowed
    [InlineData(MaxBytes + 1, Readiness.TooLarge)]
    public void The_size_limit_is_decided_on_the_first_sighting(long size, Readiness expected)
    {
        Write("pos_0730.csv", new string('x', (int)size));

        Assert.Equal(expected, ScanOne());
    }

    [Fact]
    public void Only_matching_visible_files_are_listed_whatever_their_case()
    {
        Write("pos_0730.csv", "a");
        Write("POS_0800.CSV", "a");     // a Windows till's upper-case export
        Write("pos_0830.csv.tmp", "a"); // still being written under a temporary name
        Write(".pos_0900.csv", "a");    // hidden
        Directory.CreateDirectory(Path.Combine(_dir.FullName, "archive.csv"));

        var names = _scanner.Scan().Select(f => Path.GetFileName(f.Path)).Order(StringComparer.Ordinal);

        Assert.Equal(["POS_0800.CSV", "pos_0730.csv"], names);
    }

    [Fact]
    public void A_link_to_a_valid_csv_outside_the_folder_is_refused_on_sight()
    {
        // The answer key's sibling: a perfectly readable CSV the agent must never be steered to.
        var outside = Directory.CreateTempSubdirectory("storebridge-outside-");
        try
        {
            var target = Path.Combine(outside.FullName, "incidents.csv");
            File.WriteAllText(target, "header\nrow\n");
            File.CreateSymbolicLink(Path.Combine(_dir.FullName, "pos_0730.csv"), target);

            Assert.Equal(Readiness.Refused, ScanOne());
            _time.Advance(Settle);
            Assert.Equal(Readiness.Refused, ScanOne()); // never becomes ready
        }
        finally
        {
            outside.Delete(recursive: true);
        }
    }

    [Fact]
    public void A_dangling_link_is_refused_not_silently_skipped()
    {
        File.CreateSymbolicLink(Path.Combine(_dir.FullName, "pos_0730.csv"), "/nonexistent/incidents.csv");

        Assert.Equal(Readiness.Refused, ScanOne());
    }

    [Fact]
    public void A_named_pipe_is_never_ready_so_it_is_never_opened()
    {
        if (OperatingSystem.IsWindows()) Assert.Skip("named pipes in a folder are a Unix feature");
        var path = Path.Combine(_dir.FullName, "pos_0730.csv");
        using (var mkfifo = System.Diagnostics.Process.Start("mkfifo", [path]))
        {
            mkfifo.WaitForExit();
            Assert.Equal(0, mkfifo.ExitCode);
        }

        // .NET reports a pipe as a normal file of zero bytes; opening it would block forever.
        Assert.Equal(Readiness.NotReady, ScanOne());
        _time.Advance(Settle);
        Assert.Equal(Readiness.Empty, ScanOne());
    }

    [Fact]
    public void An_empty_file_waits_like_any_other_and_can_still_fill_up()
    {
        var path = Write("pos_0730.csv", "");

        Assert.Equal(Readiness.NotReady, ScanOne()); // not reported as empty the moment it appears
        _time.Advance(Settle);
        Assert.Equal(Readiness.Empty, ScanOne());

        File.WriteAllText(path, "header\nrow\n"); // the till got round to writing it
        Assert.Equal(Readiness.NotReady, ScanOne());
        _time.Advance(Settle);
        Assert.Equal(Readiness.Ready, ScanOne());
    }

    [Fact]
    public void A_file_cut_off_mid_row_waits_longer_then_is_flagged_unterminated()
    {
        Write("pos_0730.csv", "header\nrow 1\n00132700003,4087,TOMA"); // no newline at the end
        _scanner.Scan();

        _time.Advance(Settle);
        Assert.Equal(Readiness.NotReady, ScanOne()); // stable, but not finished-looking
        _time.Advance(UnterminatedAfter - Settle - TimeSpan.FromSeconds(1));
        Assert.Equal(Readiness.NotReady, ScanOne());
        _time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(Readiness.Unterminated, ScanOne());
    }

    [Fact]
    public void A_till_that_pauses_mid_row_and_then_finishes_gives_a_ready_file()
    {
        // The case the rule exists for: read during the pause, the cut-off row would be quarantined.
        var path = Write("pos_0730.csv", "header\nrow 1\n00132700003,4087,TOMA");
        _scanner.Scan();
        _time.Advance(Settle);
        Assert.Equal(Readiness.NotReady, ScanOne());

        File.AppendAllText(path, "TOES,1,2026-11-23 08:00:00,3.27,,United Kingdom\n");

        Assert.Equal(Readiness.NotReady, ScanOne());
        _time.Advance(Settle);
        Assert.Equal(Readiness.Ready, ScanOne());
    }

    [Fact]
    public void Windows_line_endings_count_as_finished()
    {
        Write("pos_0730.csv", "header\r\nrow\r\n");
        _scanner.Scan();
        _time.Advance(Settle);

        Assert.Equal(Readiness.Ready, ScanOne());
    }

    [Fact]
    [System.Runtime.Versioning.UnsupportedOSPlatform("windows")] // tells the platform checker this test is Unix-only
    public void A_file_the_agent_may_not_open_is_refused_not_left_waiting()
    {
        if (OperatingSystem.IsWindows()) Assert.Skip("Unix permissions");
        if (Environment.UserName == "root") Assert.Skip("root ignores file permissions");
        var path = Write("pos_0730.csv", "header\nrow\n");
        File.SetUnixFileMode(path, UnixFileMode.None);
        _scanner.Scan();
        _time.Advance(Settle);

        Assert.Equal(Readiness.Refused, ScanOne());
    }

    [Fact]
    public void A_deleted_file_is_forgotten_and_starts_over_if_it_returns()
    {
        var path = Write("pos_0730.csv", "header\nrow\n");
        var written = File.GetLastWriteTimeUtc(path);
        _scanner.Scan();
        File.Delete(path);
        Assert.Empty(_scanner.Scan());

        _time.Advance(Settle);
        Write("pos_0730.csv", "header\nrow\n");
        File.SetLastWriteTimeUtc(path, written); // identical size and time to before the delete

        Assert.Equal(Readiness.NotReady, ScanOne());
    }
}
