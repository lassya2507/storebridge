using Microsoft.Extensions.Options;

namespace EdgeAgent;

/// <summary>
/// The agent's long-running loop: on every tick it polls each connector (POS exports, cooler
/// sensors, the scheduling API), then logs a heartbeat. Sending is not its job: the
/// <see cref="Sending.OutboxSender"/> runs beside it in the same host.
/// Python equivalent: a `while True:` daemon run under systemd, except the host hands us a
/// cancellation token so shutdown is orderly rather than a kill.
/// </summary>
public sealed class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _heartbeatInterval;
    private readonly IReadOnlyList<IConnector> _connectors;
    private readonly Dictionary<IConnector, Task> _running = [];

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
                // File connectors finish within this call, so "heartbeat N" also means "file poll
                // N has finished", and a file in progress is finished before shutdown is noticed.
                StartPolls(stoppingToken);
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

        try
        {
            // A poll still running (an API request) was cancelled with the token: let it finish
            // cleanly, so nothing is half stored when the process exits.
            await Task.WhenAll(_running.Values).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }

        _logger.LogInformation("EdgeAgent stopping after {Sequence} heartbeat(s).", sequence);
    }

    /// <summary>
    /// Starts a poll of every connector that is not still busy from an earlier tick. A slow source
    /// (an API backing off after 429s) is left to finish in the background while the others poll
    /// on time: one slow source never holds up the rest. This is the bulkhead pattern.
    /// </summary>
    private void StartPolls(CancellationToken stoppingToken)
    {
        foreach (var connector in _connectors)
        {
            if (_running.TryGetValue(connector, out var busy) && !busy.IsCompleted)
            {
                continue;
            }
            _running[connector] = PollAsync(connector, stoppingToken);
        }
    }

    /// <summary>
    /// A failed poll (folder unreachable, API down, disk full) is logged and retried on a later
    /// tick. Nothing was marked done, so nothing is lost by trying again. Stopping is not a
    /// failure: a cancellation when the agent is asked to stop is passed on, not logged.
    /// </summary>
    private async Task PollAsync(IConnector connector, CancellationToken stoppingToken)
    {
        try
        {
            await connector.PollAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (Exception e) when (!(e is OperationCanceledException && stoppingToken.IsCancellationRequested))
        {
            _logger.LogError(e, "{Name}: poll failed ({Error}); trying again next tick", connector.Name, e.GetType().Name);
        }
    }
}
