using System.Security.Cryptography;
using CloudService.Ingest;
using CloudService.Storage;

namespace CloudService.Tests;

/// <summary>The store on a real PostgreSQL: every message lands in exactly one table, and storing it again changes nothing.</summary>
public sealed class EventStoreTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private TestDatabase _db = null!;
    private EventStore _store = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await postgres.DatabaseAsync();
        _store = new EventStore(_db.Ingest);
    }

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    private async Task<(long Events, long Repeats, long Rejected)> Tables() =>
        (await _db.CountAsync("events"), await _db.CountAsync("repeats"), await _db.CountAsync("rejected"));

    [Fact]
    public async Task Each_event_is_stored_once_and_an_identical_copy_is_counted_as_a_repeat()
    {
        var first = await _store.StoreAsync([Messages.Event("STORE-001", "a", 0), Messages.Event("STORE-001", "b", 1), Messages.Event("STORE-001", "a", 2)], Ct);
        var later = await _store.StoreAsync([Messages.Event("STORE-001", "b", 3)], Ct);

        Assert.Equal(new BatchOutcome(Stored: 2, Repeats: 1, ReRead: 0, Rejected: 0), first);
        Assert.Equal(new BatchOutcome(0, 1, 0, 0), later);
        Assert.Equal((2, 2, 0), await Tables());
        Assert.Equal(1, await _db.CountAsync("repeats", "key = 'a' AND kafka_offset = 2"));
    }

    [Fact]
    public async Task A_stored_batch_tells_the_dashboard_once_per_store_with_new_events_and_a_reread_tells_nobody()
    {
        await using var notices = await HeardNotices.ListenAsync(_db.Reader, Ct);
        var batch = new[] { Messages.Event("STORE-001", "k1", 0), Messages.Event("STORE-001", "k2", 1), Messages.Event("STORE-002", "k3", 2) };

        await _store.StoreAsync(batch, Ct);
        Assert.Equal(["events STORE-001", "events STORE-002"], (await notices.TakeAsync(Ct)).Order());

        await _store.StoreAsync(batch, Ct); // read again after a crash: nothing new
        await _store.StoreAsync([Messages.Raw("STORE-001", "not json", 3)], Ct); // rejected: no event
        Assert.Empty(await notices.TakeAsync(Ct));
    }

    [Fact]
    public async Task Reading_a_batch_again_after_a_crash_changes_nothing()
    {
        // Stored and committed, then the service died before Kafka was told: the same messages come again.
        IReadOnlyList<KafkaMessage> batch = [
            Messages.Event("STORE-001", "a", 0), Messages.Event("STORE-001", "a", 1),
            Messages.Raw("STORE-001", "not json", 2), Messages.Event("STORE-001", "b", 3)];
        var first = await _store.StoreAsync(batch, Ct);
        var tables = await Tables();

        var again = await _store.StoreAsync(batch, Ct);

        Assert.Equal(new BatchOutcome(2, 1, 0, 1), first);
        Assert.Equal(new BatchOutcome(0, 0, 4, 0), again);
        Assert.Equal(tables, await Tables());
    }

    [Fact]
    public async Task The_same_key_with_different_content_is_rejected_and_the_first_copy_kept()
    {
        var outcome = await _store.StoreAsync([
            Messages.Event("STORE-001", "a", 0, payload: Messages.Reading("STORE-001", "a", 3.10m)),
            Messages.Event("STORE-001", "a", 1, payload: Messages.Reading("STORE-001", "a", 9.99m))], Ct);

        Assert.Equal(new BatchOutcome(1, 0, 0, 1), outcome);
        Assert.Equal(1, await _db.CountAsync("events", "(data->>'Value')::numeric = 3.10"));
        Assert.Equal(1, await _db.CountAsync("rejected", "kafka_offset = 1 AND key = 'a' AND reason LIKE 'same Key as the event at store-events/0/0, different content'"));
    }

    [Fact]
    public async Task The_same_key_from_two_stores_is_two_events()
    {
        // A store's PC is untrusted: one store sending a key another used must not hide that store's event.
        var outcome = await _store.StoreAsync([Messages.Event("STORE-001", "k", 0), Messages.Event("STORE-002", "k", 1)], Ct);

        Assert.Equal(new BatchOutcome(2, 0, 0, 0), outcome);
    }

    [Fact]
    public async Task A_bad_message_is_rejected_whole_and_does_not_stop_the_rest()
    {
        var bad = Messages.Raw("STORE-001", "{\"Version\":1, cut off", 1);
        var outcome = await _store.StoreAsync([Messages.Event("STORE-001", "a", 0), bad, Messages.Event("STORE-001", "b", 2)], Ct);

        Assert.Equal(new BatchOutcome(2, 0, 0, 1), outcome);
        await using var command = _db.Admin.CreateCommand("SELECT store_id, key, reason, message, message_sha256 FROM rejected");
        await using var row = await command.ExecuteReaderAsync(Ct);
        Assert.True(await row.ReadAsync(Ct));
        Assert.Equal("STORE-001", row.GetString(0));
        Assert.True(row.IsDBNull(1));
        Assert.StartsWith("not valid JSON", row.GetString(2), StringComparison.Ordinal);
        Assert.Equal(bad.Value, row.GetFieldValue<byte[]>(3));
        Assert.Equal(SHA256.HashData(bad.Value!), row.GetFieldValue<byte[]>(4));
    }

    [Fact]
    public async Task A_message_PostgreSQL_refuses_costs_that_message_only()
    {
        // Valid JSON that jsonb cannot hold (\u0000): it passes the envelope checks and fails the
        // batch's insert. Only that message is rejected; its neighbours are stored.
        var poison = Messages.Event("STORE-001", "p", 1, payload: Messages.Reading("STORE-001", "p").Replace("COOLER-01", "COOLER\\u0000-01", StringComparison.Ordinal));
        var outcome = await _store.StoreAsync([Messages.Event("STORE-001", "a", 0), poison, Messages.Event("STORE-001", "b", 2)], Ct);

        Assert.Equal(new BatchOutcome(2, 0, 0, 1), outcome);
        await using (var command = _db.Admin.CreateCommand("SELECT reason FROM rejected WHERE kafka_offset = 1 AND key = 'p'"))
        {
            Assert.StartsWith("PostgreSQL refused it (22P05: ", (string?)await command.ExecuteScalarAsync(Ct), StringComparison.Ordinal);
        }
        Assert.Equal(new BatchOutcome(0, 0, 3, 0), await _store.StoreAsync([Messages.Event("STORE-001", "a", 0), poison, Messages.Event("STORE-001", "b", 2)], Ct));
    }

    [Fact]
    public async Task An_event_is_stored_with_its_times_data_hash_and_kafka_position()
    {
        var message = Messages.Event("STORE-001", "a", offset: 41, partition: 2);
        await _store.StoreAsync([message], Ct);

        await using var command = _db.Admin.CreateCommand("""
            SELECT type, connector, source, stored_at, occurred_at, data->>'AssetId', message_sha256, kafka_topic, kafka_partition, kafka_offset FROM events
            """);
        await using var row = await command.ExecuteReaderAsync(Ct);
        Assert.True(await row.ReadAsync(Ct));
        Assert.Equal(("SensorReading", "Cooler", "cooler_STORE-001_COOLER-01.csv"), (row.GetString(0), row.GetString(1), row.GetString(2)));
        // PostgreSQL keeps microseconds; this stored time's seventh decimal is 0, so it comes back exact.
        Assert.Equal(new DateTime(2026, 11, 29, 6, 22, 13, DateTimeKind.Utc).AddTicks(9_959_660), row.GetDateTime(3));
        Assert.Equal(new DateTime(2026, 11, 23, 12, 4, 0, DateTimeKind.Utc), row.GetDateTime(4));
        Assert.Equal("COOLER-01", row.GetString(5));
        Assert.Equal(SHA256.HashData(message.Value!), row.GetFieldValue<byte[]>(6));
        Assert.Equal((Messages.Topic, 2, 41L), (row.GetString(7), row.GetInt32(8), row.GetInt64(9)));
    }
}
