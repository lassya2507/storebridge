using System.Diagnostics;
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

    /// <summary>
    /// One span for each file's trace in the batch, a child of the agent's send span named in the
    /// messages' header (ADR 020): this hop, from Kafka to PostgreSQL's commit, every try included.
    /// Each message then carries its span's context, which the store keeps with the event. A message
    /// read again after a crash gets a new span in the same trace; the event keeps its first.
    /// </summary>
    private static (IReadOnlyList<KafkaMessage> Traced, Dictionary<string, Activity> Spans) StoreSpans(IReadOnlyList<KafkaMessage> batch)
    {
        var spans = new Dictionary<string, Activity>(StringComparer.Ordinal);
        var current = Activity.Current;
        foreach (var group in batch.Where(m => m.TraceParent is not null).GroupBy(m => m.TraceParent!))
        {
            if (Tracing.TryParse(group.Key, out var sent)
                && Tracing.Source.StartActivity("store events", ActivityKind.Consumer, sent) is { } span)
            {
                spans[group.Key] = span.SetTag("messaging.system", "kafka").SetTag("storebridge.messages", group.Count());
            }
        }
        Activity.Current = current;
        IReadOnlyList<KafkaMessage> traced = spans.Count == 0 ? batch
            : [.. batch.Select(m => m.TraceParent is { } t && spans.TryGetValue(t, out var s) ? m with { TraceParent = Tracing.Format(s.Context) } : m)];
        return (traced, spans);
    }

    /// <summary>The same batch, until PostgreSQL has it; nothing is marked done before that.</summary>
    private async Task StoreUntilDone(IReadOnlyList<KafkaMessage> batch, CancellationToken stoppingToken)
    {
        var (traced, spans) = StoreSpans(batch);
        try
        {
            await StoreUntilDone(batch, traced, spans, stoppingToken).ConfigureAwait(false);
        }
        finally
        {
            foreach (var span in spans.Values)
            {
                span.Dispose();
            }
        }
    }

    private async Task StoreUntilDone(IReadOnlyList<KafkaMessage> batch, IReadOnlyList<KafkaMessage> traced, Dictionary<string, Activity> spans,
        CancellationToken stoppingToken)
    {
        for (var failures = 0; ; )
        {
            BatchOutcome outcome;
            try
            {
                outcome = await _store.StoreAsync(traced, stoppingToken).ConfigureAwait(false);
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
            foreach (var span in spans.Values)
            {
                // The batch's outcome: which of these messages it was is in the tables, not counted per trace.
                span.SetTag("storebridge.batch.stored", outcome.Stored).SetTag("storebridge.batch.repeats", outcome.Repeats)
                    .SetTag("storebridge.batch.read_again", outcome.ReRead).SetTag("storebridge.batch.rejected", outcome.Rejected)
                    .SetTag("storebridge.failed_tries", failures);
            }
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

    /// <summary>
    /// Runs the rules where they are due. A failure is logged and tried again after the next batch.
    /// Each run logs how long it took, the evidence for <see cref="RulesOnStop"/>, and each new alert
    /// its key: the store, the rule, the asset and when the evidence starts.
    /// </summary>
    private async Task RaiseAlerts(CancellationToken stoppingToken)
    {
        if (!_rulesDueEverywhere && _rulesDue.Count == 0)
        {
            return;
        }
        var where = _rulesDueEverywhere ? "every store" : $"{_rulesDue.Count} store(s)";
        // Not the stopping token itself: a stop gives the rules RulesOnStop to finish.
        using var rules = new CancellationTokenSource(Timeout.InfiniteTimeSpan, _time);
        using var onStop = stoppingToken.Register(() => rules.CancelAfter(RulesOnStop));
        var started = _time.GetTimestamp();
        var startedUtc = DateTimeOffset.UtcNow;
        try
        {
            var raised = await _rules.RaiseAsync(_rulesDueEverywhere ? null : _rulesDue, rules.Token).ConfigureAwait(false);
            _rulesDueEverywhere = false;
            _rulesDue.Clear();
            _logger.LogInformation("Alert rules for {Where}: {Milliseconds:0} ms, {Raised} new",
                where, _time.GetElapsedTime(started).TotalMilliseconds, raised.Count);
            foreach (var a in raised)
            {
                _logger.LogInformation("Alert raised: {Rule} ({Severity}) at {Store} for {Asset}, evidence from {EvidenceFrom:O}, raised at {RaisedAt:O}",
                    a.Rule, a.Severity, a.StoreId, Printable(a.AssetId), a.EvidenceFrom, a.RaisedAt);
                AlertSpan(a, startedUtc);
            }
        }
        catch (NpgsqlException e) when (!rules.IsCancellationRequested)
        {
            _logger.LogWarning("Alert rules not run ({Error}); they run again after the next batch",
                e is PostgresException p ? p.SqlState : e.GetType().Name);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _logger.LogWarning("Alert rules for {Where} cut off by the stop after {Milliseconds:0} ms (they may take {Limit} s); they run for every store at the next start",
                where, _time.GetElapsedTime(started).TotalMilliseconds, RulesOnStop.TotalSeconds);
            throw;
        }
    }

    /// <summary>
    /// The last hop of a file's trace (ADR 020): the rules run that raised the alert, a child of the
    /// span that stored its evidence. An alert whose evidence has no trace starts one of its own.
    /// </summary>
    private static void AlertSpan(Alert alert, DateTimeOffset started)
    {
        Tracing.TryParse(alert.Trace, out var evidence);
        using var span = Tracing.Source.StartActivity("raise alert", ActivityKind.Internal, evidence, startTime: started);
        span?.SetTag("storebridge.rule", alert.Rule).SetTag("storebridge.severity", alert.Severity)
            .SetTag("storebridge.store", alert.StoreId).SetTag("storebridge.asset", Printable(alert.AssetId));
    }

    /// <summary>
    /// An asset's name as one log line: a file's name comes from the store's PC, and a line break in
    /// it would otherwise start a log line of its own. Control characters become '?', and at most 200 are kept.
    /// </summary>
    private static string Printable(string name)
    {
        var shown = name.Length > 200 ? name[..200] : name;
        return string.Create(shown.Length, shown, (span, s) =>
        {
            for (var i = 0; i < s.Length; i++) span[i] = char.IsControl(s[i]) ? '?' : s[i];
        });
    }

    /// <summary>1 s after the first failure, doubling to a minute, each between half and all of that at random. Python: <c>random.uniform(d / 2, d)</c>.</summary>
    private static TimeSpan Pause(int failures)
    {
        var ceiling = Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), LongestPause.TotalSeconds);
        return TimeSpan.FromSeconds(ceiling * (0.5 + (Random.Shared.NextDouble() / 2)));
    }
}
