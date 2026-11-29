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
/// re-read change nothing.
/// </summary>
public sealed class EventConsumer : BackgroundService
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(60);

    private readonly IMessageSource _source;
    private readonly IEventStore _store;
    private readonly int _batchSize;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;

    public EventConsumer(IMessageSource source, IEventStore store, int batchSize, TimeProvider time, ILogger logger)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        _source = source ?? throw new ArgumentNullException(nameof(source));
        _store = store ?? throw new ArgumentNullException(nameof(store));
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
            while (!stoppingToken.IsCancellationRequested)
            {
                // Reading Kafka blocks its thread, so each turn starts on the thread pool, never on a
                // thread that only came to end a pause (a timer's, or a test's fake clock).
                await Task.Yield();
                var batch = _source.Next(_batchSize, Wait, stoppingToken);
                if (batch.Count > 0)
                {
                    await StoreUntilDone(batch, stoppingToken).ConfigureAwait(false);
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

    /// <summary>1 s after the first failure, doubling to a minute, each between half and all of that at random. Python: <c>random.uniform(d / 2, d)</c>.</summary>
    private static TimeSpan Pause(int failures)
    {
        var ceiling = Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), LongestPause.TotalSeconds);
        return TimeSpan.FromSeconds(ceiling * (0.5 + (Random.Shared.NextDouble() / 2)));
    }
}
