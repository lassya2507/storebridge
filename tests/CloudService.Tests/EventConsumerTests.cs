using System.Collections.Concurrent;
using CloudService.Ingest;
using CloudService.Storage;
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
        using var consumer = new EventConsumer(source, store, 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Contains("done 1"));
        await consumer.StopAsync(Ct);

        // Two failed tries and a third that stored it, all before "done", and the second batch read only after.
        Assert.Equal(["next", "store 0 failed", "store 0 failed", "store 0", "done 0", "next", "store 1", "done 1"],
            source.Log.Where(e => !e.StartsWith("next (empty)", StringComparison.Ordinal)).Take(8));
        Assert.Equal("close", source.Log.Last());
    }

    [Fact(Timeout = 60_000)]
    public async Task Stopping_while_the_database_is_down_marks_nothing_done()
    {
        var source = new FakeSource([Messages.Event("STORE-001", "a", 0)]);
        var store = new FlakyStore(source, failures: int.MaxValue);
        using var consumer = new EventConsumer(source, store, 500, _time, NullLogger.Instance);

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
        using var consumer = new EventConsumer(source, new EventStore(db.Ingest), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        await Drive(() => source.Log.Contains("done 2"));
        await consumer.StopAsync(Ct);

        Assert.Equal((3, 1, 1), (await db.CountAsync("events"), await db.CountAsync("repeats"), await db.CountAsync("rejected")));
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
