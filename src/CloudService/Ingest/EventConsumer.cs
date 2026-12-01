using CloudService.Alerts;
using CloudService.Storage;
using Npgsql;

namespace CloudService.Ingest;

/// <summary>Where the consumer's messages come from: Kafka, or a fake in tests.</summary>
public interface IMessageSource : IDisposable
{
    /// <summary>Up to <paramref name="max"/> messages: waits up to <paramref name="wait"/> for the first, then takes only what has already arrived.</summary>
    IReadOnlyList<KafkaMessage> Next(int max, TimeSpan wait, CancellationToken ct);

    /// <summary>Marks these messages done. Kafka's client commits them within its interval (ADR 013, decision 3).</summary>
    void Done(IReadOnlyList<KafkaMessage> batch);

    /// <summary>Commits what is done and leaves the consumer group.</summary>
    void Close();
}

/// <summary>
/// Reads the edge agents' events from Kafka and stores them (ADR 013). A batch is marked done only
/// after PostgreSQL has committed it, so a crash at any point re-reads, and the store makes a
/// re-read change nothing. Then the alert rules run for the stores in the batch (ADR 014): after
/// the events are safe, so a rule that fails never holds them up; it runs again after the next
/// batch, and at startup for every store, which catches up whatever a crash cut short.
/// </summary>
public sealed class EventConsumer : BackgroundService
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(60);

    /// <summary>
    /// How long a stop waits for the rules of what is already stored, inside Docker's 10 s. A batch is
    /// marked done before its rules run, so a stop that cut them short would leave its alerts waiting
    /// for the next start (the real run found it, 2026-12-01).
    /// </summary>
    public static readonly TimeSpan RulesOnStop = TimeSpan.FromSeconds(5);

    private readonly IMessageSource _source;
    private readonly IEventStore _store;
    private readonly IAlertRules _rules;
    private readonly int _batchSize;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;

    // Stores whose rules are due: every store until the first run succeeds, then those with new events.
    private readonly HashSet<string> _rulesDue = [];
    private bool _rulesDueEverywhere = true;

    public EventConsumer(IMessageSource source, IEventStore store, IAlertRules rules, int batchSize, TimeProvider time, ILogger logger)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        _source = source ?? throw new ArgumentNullException(nameof(source));
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _rules = rules ?? throw new ArgumentNullException(nameof(rules));
        _batchSize = batchSize;
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public override void Dispose()
    {
        _source.Dispose();
        base.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            for (var first = true; !stoppingToken.IsCancellationRequested; first = false)
            {
                // Reading Kafka blocks its thread, so each turn starts on the thread pool, never on a
                // thread that only came to end a pause (a timer's, or a test's fake clock).
                await Task.Yield();
                var batch = _source.Next(_batchSize, Wait, stoppingToken);
                if (batch.Count > 0)
                {
                    await StoreUntilDone(batch, stoppingToken).ConfigureAwait(false);
                    foreach (var m in batch)
                    {
                        if (EnvelopeReader.StoreIdOf(m.Key) is { } store) _rulesDue.Add(store);
                    }
                }
                if (first || batch.Count > 0)
                {
                    await RaiseAlerts(stoppingToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Stopping. Whatever was not marked done is read again after the restart.
        }
        finally
        {
            _source.Close();
        }
    }

    /// <summary>The same batch, until PostgreSQL has it; nothing is marked done before that.</summary>
    private async Task StoreUntilDone(IReadOnlyList<KafkaMessage> batch, CancellationToken stoppingToken)
    {
        for (var failures = 0; ; )
        {
            BatchOutcome outcome;
            try
            {
                outcome = await _store.StoreAsync(batch, stoppingToken).ConfigureAwait(false);
            }
            catch (NpgsqlException e) when (!stoppingToken.IsCancellationRequested)
            {
                var pause = Pause(++failures);
                _logger.LogWarning("PostgreSQL: a batch of {Count} not stored ({Error}); none marked done; trying again in {Seconds:0.#} s",
                    batch.Count, e is PostgresException p ? p.SqlState : e.GetType().Name, pause.TotalSeconds);
                await Task.Delay(pause, _time, stoppingToken).ConfigureAwait(false);
                continue;
            }

            _source.Done(batch);
            if (failures > 0)
            {
                _logger.LogInformation("PostgreSQL: storing again after {Failures} failed tries", failures);
            }
            _logger.LogInformation("Stored {Stored} events; {Repeats} repeats, {ReRead} read again, {Rejected} rejected",
                outcome.Stored, outcome.Repeats, outcome.ReRead, outcome.Rejected);
            if (outcome.Rejected > 0)
            {
                _logger.LogWarning("{Rejected} messages rejected; each is in the rejected table with its reason", outcome.Rejected);
            }
            return;
        }
    }

    /// <summary>Runs the rules where they are due. A failure is logged and tried again after the next batch.</summary>
    private async Task RaiseAlerts(CancellationToken stoppingToken)
    {
        if (!_rulesDueEverywhere && _rulesDue.Count == 0)
        {
            return;
        }
        // Not the stopping token itself: a stop gives the rules RulesOnStop to finish.
        using var rules = new CancellationTokenSource(Timeout.InfiniteTimeSpan, _time);
        using var onStop = stoppingToken.Register(() => rules.CancelAfter(RulesOnStop));
        try
        {
            var raised = await _rules.RaiseAsync(_rulesDueEverywhere ? null : _rulesDue, rules.Token).ConfigureAwait(false);
            _rulesDueEverywhere = false;
            _rulesDue.Clear();
            if (raised > 0)
            {
                _logger.LogInformation("Alerts: {Raised} new", raised);
            }
        }
        catch (NpgsqlException e) when (!rules.IsCancellationRequested)
        {
            _logger.LogWarning("Alert rules not run ({Error}); they run again after the next batch",
                e is PostgresException p ? p.SqlState : e.GetType().Name);
        }
    }

    /// <summary>1 s after the first failure, doubling to a minute, each between half and all of that at random. Python: <c>random.uniform(d / 2, d)</c>.</summary>
    private static TimeSpan Pause(int failures)
    {
        var ceiling = Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), LongestPause.TotalSeconds);
        return TimeSpan.FromSeconds(ceiling * (0.5 + (Random.Shared.NextDouble() / 2)));
    }
}
