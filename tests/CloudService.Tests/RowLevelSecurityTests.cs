using CloudService.Storage;
using Npgsql;

namespace CloudService.Tests;

/// <summary>
/// The reader role sees one store's rows, the one set for its transaction, and nothing otherwise.
/// PostgreSQL enforces it, so a query without a WHERE clause still cannot show another store.
/// </summary>
public sealed class RowLevelSecurityTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private TestDatabase _db = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await postgres.DatabaseAsync();
        var store = new EventStore(_db.Ingest);
        // Per store: two events, one repeat, one rejected.
        await store.StoreAsync([
            Messages.Event("STORE-001", "a1", 0), Messages.Event("STORE-001", "a2", 1), Messages.Event("STORE-001", "a1", 2),
            Messages.Raw("STORE-001", "not json", 3),
            Messages.Event("STORE-002", "b1", 4), Messages.Event("STORE-002", "b2", 5), Messages.Event("STORE-002", "b1", 6),
            Messages.Raw("STORE-002", "not json", 7),
        ], Ct);
    }

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    [Fact]
    public async Task A_reader_scoped_to_a_store_sees_only_that_stores_rows_in_every_table()
    {
        await using var connection = await _db.Reader.OpenConnectionAsync(Ct);
        await using var transaction = await connection.BeginTransactionAsync(Ct);
        await StoreScope.EnterAsync(transaction, "STORE-001", Ct);

        Assert.Equal(["STORE-001", "STORE-001"], await Stores(connection, "events"));
        Assert.Equal(["STORE-001"], await Stores(connection, "repeats"));
        Assert.Equal(["STORE-001"], await Stores(connection, "rejected"));
    }

    [Fact]
    public async Task A_reader_with_no_store_set_sees_nothing()
    {
        await using var connection = await _db.Reader.OpenConnectionAsync(Ct);
        foreach (var table in new[] { "events", "repeats", "rejected" })
        {
            Assert.Empty(await Stores(connection, table));
        }
    }

    [Fact]
    public async Task The_store_ends_with_its_transaction_so_a_pooled_connection_carries_none_into_the_next()
    {
        await using var connection = await _db.Reader.OpenConnectionAsync(Ct);
        await using (var transaction = await connection.BeginTransactionAsync(Ct))
        {
            await StoreScope.EnterAsync(transaction, "STORE-002", Ct);
            Assert.Equal(2, (await Stores(connection, "events")).Count);
            await transaction.CommitAsync(Ct);
        }
        // The same connection, the next request: the setting is now '' and matches no store.
        Assert.Empty(await Stores(connection, "events"));
    }

    [Fact]
    public async Task The_consumer_sees_every_store()
    {
        await using var connection = await _db.Ingest.OpenConnectionAsync(Ct);
        Assert.Equal(["STORE-001", "STORE-001", "STORE-002", "STORE-002"], await Stores(connection, "events"));
    }

    private static async Task<List<string>> Stores(NpgsqlConnection connection, string table)
    {
        await using var command = new NpgsqlCommand($"SELECT store_id FROM {table} ORDER BY store_id", connection);
        await using var rows = await command.ExecuteReaderAsync(Ct);
        var stores = new List<string>();
        while (await rows.ReadAsync(Ct))
        {
            stores.Add(rows.GetString(0));
        }
        return stores;
    }
}
