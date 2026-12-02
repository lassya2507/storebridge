using System.Collections.Concurrent;
using CloudService.Alerts;
using CloudService.Ingest;
using CloudService.Storage;
using EdgeAgent.Tests;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace CloudService.Tests;

/// <summary>The consumer's loop: a batch is marked done only after it is stored. Kafka is played by <see cref="FakeSource"/>.</summary>
public sealed class EventConsumerTests(PostgresFixture postgres)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 29, 9, 0, 0, TimeSpan.Zero));

    [Fact(Timeout = 60_000)] // a consumer stuck on the test's thread fails, instead of hanging the run
    public async Task A_batch_is_marked_done_only_after_it_is_stored_and_is_retried_without_reading_more()
    {
        var source = new FakeSource([Messages.Event("STORE-001", "a", 0)], [Messages.Event("STORE-001", "b", 1)]);
        var store = new FlakyStore(source, failures: 2);
        using var consumer = new EventConsumer(source, store, new FakeRules(source), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Contains("done 1"));
        await consumer.StopAsync(Ct);

        // Two failed tries and a third that stored it, all before "done", and the second batch read only after.
        Assert.Equal(["next", "store 0 failed", "store 0 failed", "store 0", "done 0", "rules everywhere", "next", "store 1", "done 1", "rules STORE-001"],
            source.Log.Where(e => !e.StartsWith("next (empty)", StringComparison.Ordinal)).Take(10));
        Assert.Equal("close", source.Log.Last());
    }

    [Fact(Timeout = 60_000)]
    public async Task Stopping_while_the_database_is_down_marks_nothing_done()
    {
        var source = new FakeSource([Messages.Event("STORE-001", "a", 0)]);
        var store = new FlakyStore(source, failures: int.MaxValue);
        using var consumer = new EventConsumer(source, store, new FakeRules(source), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Count(e => e == "store 0 failed") >= 3);
        await consumer.StopAsync(Ct);

        Assert.DoesNotContain(source.Log, e => e.StartsWith("done", StringComparison.Ordinal));
        Assert.Equal("close", source.Log.Last()); // what was done is committed; this batch is read again after the restart
    }

    [Fact(Timeout = 60_000)]
    public async Task The_consumer_and_the_real_store_keep_one_copy_of_each_event()
    {
        await using var db = await postgres.DatabaseAsync();
        var source = new FakeSource(
            [Messages.Event("STORE-001", "a", 0), Messages.Event("STORE-001", "b", 1)],
            [Messages.Event("STORE-001", "b", 2), Messages.Raw("STORE-001", "garbage", 3), Messages.Event("STORE-002", "a", 4)]);
        using var consumer = new EventConsumer(source, new EventStore(db.Ingest), new FakeRules(source), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Contains("done 2"));
        await consumer.StopAsync(Ct);

        Assert.Equal((3, 1, 1), (await db.CountAsync("events"), await db.CountAsync("repeats"), await db.CountAsync("rejected")));
    }

    /// <summary>At startup for every store, then for the stores each batch brought; never on a turn that read nothing.</summary>
    [Fact(Timeout = 60_000)]
    public async Task The_rules_run_everywhere_at_startup_then_for_each_batchs_stores()
    {
        var source = new FakeSource([Messages.Event("STORE-001", "a", 0), Messages.Event("STORE-002", "b", 1)], [Messages.Event("STORE-002", "c", 2)]);
        using var consumer = new EventConsumer(source, new FlakyStore(source, failures: 0), new FakeRules(source), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Count(e => e == "next (empty)") >= 5);
        await consumer.StopAsync(Ct);

        Assert.Equal(["rules everywhere", "rules STORE-002"], source.Log.Where(e => e.StartsWith("rules", StringComparison.Ordinal)));
    }

    /// <summary>After a crash between storing and the rules, the restart catches up even with nothing new to read.</summary>
    [Fact(Timeout = 60_000)]
    public async Task The_rules_run_everywhere_at_startup_even_with_nothing_to_read()
    {
        var source = new FakeSource();
        using var consumer = new EventConsumer(source, new FlakyStore(source, failures: 0), new FakeRules(source), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Count(e => e == "next (empty)") >= 5);
        await consumer.StopAsync(Ct);

        Assert.Equal(["rules everywhere"], source.Log.Where(e => e.StartsWith("rules", StringComparison.Ordinal)));
    }

    /// <summary>A rule that fails never holds the events up, and runs again, everywhere still due, after the next batch.</summary>
    [Fact(Timeout = 60_000)]
    public async Task A_rules_failure_holds_nothing_up_and_they_run_again_after_the_next_batch()
    {
        var source = new FakeSource([Messages.Event("STORE-001", "a", 0)], [Messages.Event("STORE-002", "b", 1)], [Messages.Event("STORE-001", "c", 2)]);
        using var consumer = new EventConsumer(source, new FlakyStore(source, failures: 0), new FakeRules(source, failures: 1), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Contains("done 2") && source.Log.Count(e => e.StartsWith("rules", StringComparison.Ordinal)) >= 3);
        await consumer.StopAsync(Ct);

        Assert.Equal(["done 0", "rules everywhere failed", "done 1", "rules everywhere", "done 2", "rules STORE-001"],
            source.Log.Where(e => e.StartsWith("done", StringComparison.Ordinal) || e.StartsWith("rules", StringComparison.Ordinal)));
    }

    /// <summary>
    /// A batch is marked done before its rules run, so a stop right then lets them finish: the alerts for
    /// what is stored do not wait for the next start. Rules that hang are cut off, so the stop still ends.
    /// </summary>
    [Fact(Timeout = 60_000)]
    public async Task A_stop_while_the_rules_run_lets_them_finish_and_cuts_off_rules_that_hang()
    {
        var source = new FakeSource([Messages.Event("STORE-001", "a", 0)]);
        var rules = new SlowRules(source);
        using (var consumer = new EventConsumer(source, new FlakyStore(source, failures: 0), rules, 500, _time, NullLogger.Instance))
        {
            await consumer.StartAsync(TestContext.Current.CancellationToken);
            await Drive(() => rules.Started);
            var stopping = consumer.StopAsync(Ct);
            _time.Advance(EventConsumer.RulesOnStop - TimeSpan.FromSeconds(1));
            Assert.False(rules.Cancelled); // still let to finish
            rules.Finish();
            await stopping;
        }
        Assert.Equal(["store 0", "done 0", "rules everywhere", "close"], source.Log.Where(e => e is not ("next" or "next (empty)")));

        var hung = new SlowRules(source);
        var log = new ListLogger<EventConsumer>();
        using (var consumer = new EventConsumer(new FakeSource([Messages.Event("STORE-001", "b", 1)]), new FlakyStore(source, failures: 0), hung, 500, _time, log))
        {
            await consumer.StartAsync(Ct);
            await Drive(() => hung.Started);
            var stopping = consumer.StopAsync(Ct);
            _time.Advance(EventConsumer.RulesOnStop);
            await stopping; // ends, the rules cut off
        }
        Assert.True(hung.Cancelled);
        Assert.Contains(log.Entries, e => e.StartsWith("Alert rules for every store cut off by the stop after", StringComparison.Ordinal)
            && e.EndsWith("ms (they may take 5 s); they run for every store at the next start", StringComparison.Ordinal));
    }

    /// <summary>
    /// Every rules run logs how long it took, the evidence for <see cref="EventConsumer.RulesOnStop"/>,
    /// and each new alert its key, on one line even when a file's name from the store holds a line break.
    /// </summary>
    [Fact(Timeout = 60_000)]
    public async Task Each_rules_run_logs_how_long_it_took_and_each_new_alert_on_one_line()
    {
        var source = new FakeSource([Messages.Event("STORE-001", "a", 0)], [Messages.Event("STORE-001", "b", 1)]);
        var at = new DateTimeOffset(2026, 11, 23, 10, 20, 0, TimeSpan.Zero);
        var rules = new TimedRules(_time, TimeSpan.FromMilliseconds(1234),
            new Alert("STORE-001", "file_not_read", "pos.csv\ninfo: forged line", at, at, "warning", "{}"));
        var log = new ListLogger<EventConsumer>();
        using var consumer = new EventConsumer(source, new FlakyStore(source, failures: 0), rules, 500, _time, log);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        for (var i = 0; i < 2000 && rules.Runs < 2; i++) await Task.Delay(2, Ct); // the clock moves only inside the rules
        await consumer.StopAsync(Ct);

        Assert.Equal([
            "Alert rules for every store: 1234 ms, 1 new",
            "Alert raised: file_not_read (warning) at STORE-001 for pos.csv?info: forged line, evidence from 2026-11-23T10:20:00.0000000+00:00, raised at 2026-11-23T10:20:00.0000000+00:00",
            "Alert rules for 1 store(s): 1234 ms, 0 new"], log.Entries.Where(e => e.StartsWith("Alert", StringComparison.Ordinal)));
    }

    /// <summary>Rules that take <paramref name="takes"/> on the test's clock and raise <paramref name="first"/> on their first run only.</summary>
    private sealed class TimedRules(FakeTimeProvider time, TimeSpan takes, Alert first) : IAlertRules
    {
        private int _runs;

        public int Runs => Volatile.Read(ref _runs);

        public Task<IReadOnlyList<Alert>> RaiseAsync(IReadOnlyCollection<string>? stores, CancellationToken ct)
        {
            time.Advance(takes);
            return Task.FromResult<IReadOnlyList<Alert>>(Interlocked.Increment(ref _runs) == 1 ? [first] : []);
        }
    }

    /// <summary>Moves the fake clock a second at a time, so the consumer's pauses pass, until the condition holds.</summary>
    private async Task Drive(Func<bool> done)
    {
        for (var step = 0; step < 2000 && !done(); step++)
        {
            await Task.Delay(2, Ct);
            _time.Advance(TimeSpan.FromSeconds(1));
        }
        Assert.True(done(), "the consumer did not get there");
    }

    /// <summary>Hands out the batches in order, then nothing; records every call.</summary>
    private sealed class FakeSource(params IReadOnlyList<KafkaMessage>[] batches) : IMessageSource
    {
        private readonly ConcurrentQueue<IReadOnlyList<KafkaMessage>> _batches = new(batches);
        private readonly ConcurrentQueue<string> _log = new();

        public IReadOnlyList<string> Log => [.. _log];

        public void Record(string entry) => _log.Enqueue(entry);

        public IReadOnlyList<KafkaMessage> Next(int max, TimeSpan wait, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (_batches.TryDequeue(out var batch))
            {
                Record("next");
                return batch;
            }
            Record("next (empty)");
            Thread.Sleep(1);
            return [];
        }

        public void Done(IReadOnlyList<KafkaMessage> batch) => Record($"done {batch[0].Offset}");

        public void Close() => Record("close");

        public void Dispose() { }
    }

    /// <summary>Records where the rules were asked to run; fails the first <paramref name="failures"/> as a lost connection would.</summary>
    private sealed class FakeRules(FakeSource source, int failures = 0) : IAlertRules
    {
        private int _left = failures;

        public Task<IReadOnlyList<Alert>> RaiseAsync(IReadOnlyCollection<string>? stores, CancellationToken ct)
        {
            var where = stores is null ? "everywhere" : string.Join(",", stores.Order());
            if (_left-- > 0)
            {
                source.Record($"rules {where} failed");
                throw new NpgsqlException("connection lost");
            }
            source.Record($"rules {where}");
            return Task.FromResult<IReadOnlyList<Alert>>([]);
        }
    }

    /// <summary>Rules that run until the test lets them finish, or their token is cancelled.</summary>
    private sealed class SlowRules(FakeSource source) : IAlertRules
    {
        private readonly TaskCompletionSource _finish = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private volatile bool _started, _cancelled;

        public bool Started => _started;
        public bool Cancelled => _cancelled;

        public void Finish() => _finish.TrySetResult();

        public async Task<IReadOnlyList<Alert>> RaiseAsync(IReadOnlyCollection<string>? stores, CancellationToken ct)
        {
            _started = true;
            try
            {
                await _finish.Task.WaitAsync(ct);
            }
            catch (OperationCanceledException)
            {
                _cancelled = true;
                throw;
            }
            source.Record($"rules {(stores is null ? "everywhere" : string.Join(",", stores.Order()))}");
            return [];
        }
    }

    /// <summary>Fails the first <paramref name="failures"/> tries as a lost connection would, then succeeds.</summary>
    private sealed class FlakyStore(FakeSource source, int failures) : IEventStore
    {
        private int _left = failures;

        public Task<BatchOutcome> StoreAsync(IReadOnlyList<KafkaMessage> batch, CancellationToken ct)
        {
            if (_left-- > 0)
            {
                source.Record($"store {batch[0].Offset} failed");
                throw new NpgsqlException("connection lost");
            }
            source.Record($"store {batch[0].Offset}");
            return Task.FromResult(new BatchOutcome(batch.Count, 0, 0, 0));
        }
    }
}
