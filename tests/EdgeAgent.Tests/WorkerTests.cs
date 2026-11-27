using EdgeAgent.FileDrop;
using EdgeAgent.Pos;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

/// <summary>The real worker with a real connector, ledger and stand-in store on temporary folders.</summary>
public sealed class WorkerTests : IDisposable
{
    private const int HeartbeatSeconds = 30;
    private const string StartedLine = "EdgeAgent started";

    private readonly DirectoryInfo _drop = Directory.CreateTempSubdirectory("storebridge-drop-");
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-state-");
    private readonly List<IDisposable> _owned = [];

    public void Dispose()
    {
        _owned.ForEach(d => d.Dispose());
        if (_drop.Exists) _drop.Delete(recursive: true);
        _state.Delete(recursive: true);
    }

    /// <summary>How long a test waits for a background continuation before giving up.</summary>
    private static readonly TimeSpan SyncTimeout = TimeSpan.FromSeconds(5);

    private static readonly DateTimeOffset StartOfDay =
        new(2026, 11, 21, 8, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Logs_one_heartbeat_per_interval_on_the_injected_clock()
    {
        var time = new FakeTimeProvider(StartOfDay);
        var logger = new ListLogger<Worker>();
        var worker = NewWorker(logger, time);

        await worker.StartAsync(CancellationToken.None);
        await WaitForStartupAsync(logger);

        // Three intervals of simulated time. Nothing actually waits 30 seconds.
        for (var expected = 1; expected <= 3; expected++)
        {
            time.Advance(TimeSpan.FromSeconds(HeartbeatSeconds));
            await WaitForHeartbeatsAsync(logger, expected);
        }

        await worker.StopAsync(CancellationToken.None);

        var heartbeats = Heartbeats(logger);
        Assert.Equal(3, heartbeats.Count);

        // The timestamp comes from the fake clock, which proves the loop is driven by the
        // injected TimeProvider and not by wall-clock time: 08:00:00 + 3 x 30s = 08:01:30.
        Assert.Contains("EdgeAgent heartbeat 3 at 2026-11-21T08:01:30", heartbeats[2], StringComparison.Ordinal);
    }

    [Fact]
    public async Task Stops_cleanly_when_the_host_shuts_down()
    {
        var time = new FakeTimeProvider(StartOfDay);
        var logger = new ListLogger<Worker>();
        var worker = NewWorker(logger, time);

        await worker.StartAsync(CancellationToken.None);
        await WaitForStartupAsync(logger);

        time.Advance(TimeSpan.FromSeconds(HeartbeatSeconds));
        await WaitForHeartbeatsAsync(logger, 1);

        // This is what `docker stop` triggers. It must not throw.
        await worker.StopAsync(CancellationToken.None);

        Assert.NotNull(worker.ExecuteTask);

        // Completed *successfully*, not faulted or cancelled: a faulted task here is what
        // would make the container exit non-zero on shutdown.
        Assert.True(worker.ExecuteTask.IsCompletedSuccessfully);
        Assert.Contains(
            logger.Entries,
            entry => entry.Contains("stopping after 1 heartbeat", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Reads_a_dropped_file_on_its_ticks_and_stores_it_in_the_state_folder()
    {
        File.WriteAllText(Path.Combine(_drop.FullName, "pos_0730.csv"),
            "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country\n" +
            "00132700001,4087,TOMATOES,2,2026-11-23 07:03:00,3.27,,United Kingdom\n" +
            "00132700002,5012,MILK,1,2026-11-23 07:05:00,1.45,12345,United Kingdom\n");
        var time = new FakeTimeProvider(StartOfDay);
        var logger = new ListLogger<Worker>();
        var worker = NewWorker(logger, time);

        await worker.StartAsync(CancellationToken.None);
        await WaitForStartupAsync(logger);
        for (var tick = 1; tick <= 2; tick++) // first sighting, then unchanged for longer than the settle time
        {
            time.Advance(TimeSpan.FromSeconds(HeartbeatSeconds));
            await WaitForHeartbeatsAsync(logger, tick);
        }
        await worker.StopAsync(CancellationToken.None);
        _owned.ForEach(d => d.Dispose());
        _owned.Clear();

        var stored = File.ReadAllLines(Path.Combine(_state.FullName, FileDropSetup.PosLinesFile));
        Assert.Equal(2, stored.Length);
        Assert.Contains("\"Invoice\":\"00132700002\"", stored[1], StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_connector_that_keeps_failing_does_not_stop_the_others()
    {
        File.WriteAllText(Path.Combine(_drop.FullName, "pos_0730.csv"),
            "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country\n" +
            "00132700001,4087,TOMATOES,2,2026-11-23 07:03:00,3.27,,United Kingdom\n");
        var time = new FakeTimeProvider(StartOfDay);
        var logger = new ListLogger<Worker>();
        var worker = NewWorker(logger, time, first: new BrokenConnector()); // polled before POS on every tick

        await worker.StartAsync(CancellationToken.None);
        await WaitForStartupAsync(logger);
        for (var tick = 1; tick <= 2; tick++)
        {
            time.Advance(TimeSpan.FromSeconds(HeartbeatSeconds));
            await WaitForHeartbeatsAsync(logger, tick);
        }
        await worker.StopAsync(CancellationToken.None);
        _owned.ForEach(d => d.Dispose());
        _owned.Clear();

        Assert.Equal(2, logger.Entries.Count(e => e.Contains("Broken: poll failed", StringComparison.Ordinal)));
        Assert.Single(File.ReadAllLines(Path.Combine(_state.FullName, FileDropSetup.PosLinesFile)));
    }

    [Fact]
    public async Task A_slow_connector_does_not_hold_up_the_others()
    {
        File.WriteAllText(Path.Combine(_drop.FullName, "pos_0730.csv"),
            "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country\n" +
            "00132700001,4087,TOMATOES,2,2026-11-23 07:03:00,3.27,,United Kingdom\n");
        var time = new FakeTimeProvider(StartOfDay);
        var logger = new ListLogger<Worker>();
        var slow = new SlowConnector();
        var worker = NewWorker(logger, time, first: slow); // an API that never answers

        await worker.StartAsync(CancellationToken.None);
        await WaitForStartupAsync(logger);
        for (var tick = 1; tick <= 2; tick++)
        {
            time.Advance(TimeSpan.FromSeconds(HeartbeatSeconds));
            await WaitForHeartbeatsAsync(logger, tick);
        }
        await worker.StopAsync(CancellationToken.None);
        _owned.ForEach(d => d.Dispose());
        _owned.Clear();

        Assert.Single(File.ReadAllLines(Path.Combine(_state.FullName, FileDropSetup.PosLinesFile))); // POS kept to time
        Assert.Equal(1, slow.Calls); // still busy on the second tick, so not started twice
        Assert.True(worker.ExecuteTask!.IsCompletedSuccessfully); // its cancelled poll was awaited at shutdown
    }

    private sealed class SlowConnector : IConnector
    {
        public string Name => "Slow";

        public int Calls { get; private set; }

        public Task PollAsync(CancellationToken cancellationToken)
        {
            Calls++;
            return Task.Delay(Timeout.Infinite, cancellationToken);
        }
    }

    private sealed class BrokenConnector : IConnector
    {
        public string Name => "Broken";

        public Task PollAsync(CancellationToken cancellationToken) => throw new IOException("sensor gateway share unreachable");
    }

    [Fact]
    public async Task A_failed_poll_is_logged_and_the_agent_keeps_ticking()
    {
        var time = new FakeTimeProvider(StartOfDay);
        var logger = new ListLogger<Worker>();
        var worker = NewWorker(logger, time);
        _drop.Delete(recursive: true); // the drop folder's network share went away

        await worker.StartAsync(CancellationToken.None);
        await WaitForStartupAsync(logger);
        for (var tick = 1; tick <= 2; tick++)
        {
            time.Advance(TimeSpan.FromSeconds(HeartbeatSeconds));
            await WaitForHeartbeatsAsync(logger, tick);
        }
        await worker.StopAsync(CancellationToken.None);

        Assert.True(worker.ExecuteTask!.IsCompletedSuccessfully);
        Assert.Equal(2, logger.Entries.Count(e => e.Contains("POS: poll failed (DirectoryNotFoundException)", StringComparison.Ordinal)));
    }

    /// <param name="first">An extra connector started before the POS one on every tick, if given.</param>
    private Worker NewWorker(ListLogger<Worker> logger, TimeProvider time, IConnector? first = null)
    {
        var ledger = new FileLedger(Path.Combine(_state.FullName, FileDropSetup.PosLedgerFile));
        var sink = new JsonLinesSink<PosLine>(_state.FullName, FileDropSetup.PosLinesFile, FileDropSetup.PosQuarantineFile);
        _owned.AddRange([ledger, sink]);
        var london = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        var pos = new FileDropConnector<PosLine>(
            "POS", new DropFolderScanner(_drop.FullName, "*.csv", 1_000_000, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(100), time),
            ledger, sink, (csv, file) => PosCsvParser.Parse(csv, new PosColumnMap(), "STORE-001", file, london),
            "STORE-001", time, new ListLogger<FileDropConnector<PosLine>>());
        IConnector[] connectors = first is null ? [pos] : [first, pos];
        return new(logger, Options.Create(new EdgeAgentOptions { HeartbeatSeconds = HeartbeatSeconds }), time, connectors);
    }

    private static List<string> Heartbeats(ListLogger<Worker> logger) =>
        logger.Entries.Where(e => e.Contains("heartbeat ", StringComparison.Ordinal)).ToList();

    /// <summary>
    /// Barrier: the worker logs its startup line only after the heartbeat timer is armed, so
    /// once that line is visible the fake clock can be advanced without racing the worker.
    /// Advancing before the timer exists is a silent no-op -- this is the bug this barrier
    /// exists to prevent.
    /// </summary>
    private static Task WaitForStartupAsync(ListLogger<Worker> logger) =>
        WaitUntilAsync(
            logger,
            entries => entries.Any(e => e.Contains(StartedLine, StringComparison.Ordinal)),
            "the worker to arm its heartbeat timer");

    private static Task WaitForHeartbeatsAsync(ListLogger<Worker> logger, int expected) =>
        WaitUntilAsync(
            logger,
            entries => entries.Count(e => e.Contains("heartbeat ", StringComparison.Ordinal)) >= expected,
            $"{expected} heartbeat(s)");

    /// <summary>
    /// Polls the captured log until a condition holds. The short real delay is thread
    /// synchronisation only (the worker resumes on a thread-pool thread) -- it is not
    /// simulated time, and no test waits a heartbeat interval in real seconds.
    /// </summary>
    private static async Task WaitUntilAsync(
        ListLogger<Worker> logger,
        Func<IReadOnlyList<string>, bool> condition,
        string what)
    {
        var deadline = DateTime.UtcNow + SyncTimeout;

        while (DateTime.UtcNow < deadline)
        {
            if (condition(logger.Entries))
            {
                return;
            }

            await Task.Delay(5);
        }

        Assert.Fail(
            $"Timed out after {SyncTimeout.TotalSeconds}s waiting for {what}. " +
            $"Captured: [{string.Join(" | ", logger.Entries)}]");
    }
}
