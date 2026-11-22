using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

public sealed class WorkerTests
{
    private const int HeartbeatSeconds = 30;
    private const string StartedLine = "EdgeAgent started";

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

    private static Worker NewWorker(ListLogger<Worker> logger, TimeProvider time) =>
        new(logger, Options.Create(new EdgeAgentOptions { HeartbeatSeconds = HeartbeatSeconds }), time);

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
