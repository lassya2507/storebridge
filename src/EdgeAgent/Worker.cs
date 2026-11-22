using Microsoft.Extensions.Options;

namespace EdgeAgent;

/// <summary>
/// The agent's long-running loop. For now it only proves the process is alive; later steps
/// add connectors, mapping, quarantine and the SQLite outbox inside this same host.
/// Python equivalent: a `while True:` daemon run under systemd, except the host hands us a
/// cancellation token so shutdown is orderly rather than a kill.
/// </summary>
public sealed class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _heartbeatInterval;

    public Worker(ILogger<Worker> logger, IOptions<EdgeAgentOptions> options, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(options);

        _logger = logger;
        _timeProvider = timeProvider;
        _heartbeatInterval = TimeSpan.FromSeconds(options.Value.HeartbeatSeconds);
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
            "EdgeAgent started. Heartbeat every {HeartbeatSeconds}s.",
            _heartbeatInterval.TotalSeconds);

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                sequence++;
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
}
