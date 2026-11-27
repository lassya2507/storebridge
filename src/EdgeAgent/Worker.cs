using Microsoft.Extensions.Options;

namespace EdgeAgent;

/// <summary>
/// The agent's long-running loop: on every tick it polls each connector (POS exports, cooler
/// sensors), then logs a heartbeat. Later items add the outbox drain inside this same host.
/// Python equivalent: a `while True:` daemon run under systemd, except the host hands us a
/// cancellation token so shutdown is orderly rather than a kill.
/// </summary>
public sealed class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _heartbeatInterval;
    private readonly IReadOnlyList<IConnector> _connectors;

    /// <param name="connectors">Every registered connector; the container passes them all.</param>
    public Worker(
        ILogger<Worker> logger, IOptions<EdgeAgentOptions> options, TimeProvider timeProvider,
        IEnumerable<IConnector> connectors)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(connectors);

        _logger = logger;
        _timeProvider = timeProvider;
        _heartbeatInterval = TimeSpan.FromSeconds(options.Value.HeartbeatSeconds);
        _connectors = [.. connectors];
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // PeriodicTimer takes the clock as a dependency, so tests can drive time instead of
        // waiting for it. It also does not drift the way `delay(interval)` in a loop does.
        using var timer = new PeriodicTimer(_heartbeatInterval, _timeProvider);
        var sequence = 0L;

        // Logged *after* the timer is armed, so the line means "the agent is now ticking"
        // rather than "the agent is about to try". Tests rely on that ordering as a barrier
        // before they drive the clock.
        _logger.LogInformation(
            "EdgeAgent started. Heartbeat every {HeartbeatSeconds}s. Connectors: {Connectors}.",
            _heartbeatInterval.TotalSeconds, string.Join(", ", _connectors.Select(c => c.Name)));

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                sequence++;
                // Before the heartbeat line, so "heartbeat N" also means "poll N has finished".
                // A file in progress is finished before shutdown is noticed: never stop mid-file.
                PollAll();
                _logger.LogInformation(
                    "EdgeAgent heartbeat {Sequence} at {Timestamp:O}",
                    sequence,
                    _timeProvider.GetUtcNow());
            }
        }
        catch (OperationCanceledException)
        {
            // Expected: `docker stop` sends SIGTERM, the host cancels stoppingToken.
            // Swallowing it here is what makes shutdown exit 0 instead of faulting.
        }

        _logger.LogInformation("EdgeAgent stopping after {Sequence} heartbeat(s).", sequence);
    }

    /// <summary>
    /// A failed poll (folder unreachable, disk full) is logged and retried on the next tick. It
    /// never stops the agent or the other connectors: the ledger was not updated, so nothing is
    /// lost by trying again.
    /// </summary>
    private void PollAll()
    {
        foreach (var connector in _connectors)
        {
            try
            {
                connector.Poll();
            }
            catch (Exception e)
            {
                _logger.LogError(e, "{Name} drop: poll failed ({Error}); trying again next tick", connector.Name, e.GetType().Name);
            }
        }
    }
}
