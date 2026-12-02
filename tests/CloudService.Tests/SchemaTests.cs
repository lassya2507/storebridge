using CloudService.Storage;
using Npgsql;

namespace CloudService.Tests;

/// <summary>The schema, its migrations and the two roles, on a real PostgreSQL.</summary>
public sealed class SchemaTests(PostgresFixture postgres)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly string[] Tables = ["alerts", "events", "repeats", "rejected"];

    [Fact]
    public async Task Migrating_records_the_version_and_a_second_run_changes_nothing()
    {
        await using var db = await postgres.DatabaseAsync();
        await PostgresFixture.MigrateAsync(db);

        Assert.Equal(Schema.Version, (int)(await Scalar(db.Admin, "SELECT max(version) FROM schema_version"))!);
        Assert.Equal(Schema.Version, await db.CountAsync("schema_version"));
        Assert.Equal(Enumerable.Range(1, Schema.Version), Schema.Files().Select(f => f.Version));
    }

    [Fact]
    public async Task A_database_from_a_newer_service_is_refused_unchanged()
    {
        await using var db = await postgres.DatabaseAsync();
        await Execute(db.Admin, $"INSERT INTO schema_version (version, name) VALUES ({Schema.Version + 1}, 'from_the_future')");

        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => PostgresFixture.MigrateAsync(db));
        Assert.Contains("newer than this service's", e.Message);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Schema.RequireReadyAsync(db.Ingest, Ct));
    }

    [Fact]
    public async Task The_service_starts_only_as_a_restricted_role_on_a_migrated_database()
    {
        await using var db = await postgres.DatabaseAsync();
        await Schema.RequireReadyAsync(db.Ingest, Ct);
        await Schema.RequireReadyAsync(db.Reader, Ct);

        // The admin is a superuser: row-level security would not apply to it.
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => Schema.RequireReadyAsync(db.Admin, Ct));
        Assert.Contains("passes row-level security", e.Message);

        // The roles exist server-wide, so they can log in to a database never migrated.
        await using var empty = await postgres.EmptyDatabaseAsync();
        var notMigrated = await Assert.ThrowsAsync<InvalidOperationException>(() => Schema.RequireReadyAsync(empty.Ingest, Ct));
        Assert.Contains("version 0", notMigrated.Message);
    }

    [Fact]
    public async Task Every_table_has_row_level_security_on_even_for_its_owner()
    {
        await using var db = await postgres.DatabaseAsync();
        await using var command = db.Admin.CreateCommand("""
            SELECT relname, relrowsecurity, relforcerowsecurity FROM pg_class
            WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace AND relname <> 'schema_version'
            ORDER BY relname
            """);
        await using var rows = await command.ExecuteReaderAsync(Ct);
        var found = new List<string>();
        while (await rows.ReadAsync(Ct))
        {
            found.Add(rows.GetString(0));
            Assert.True(rows.GetBoolean(1), $"{rows.GetString(0)}: row-level security off");
            Assert.True(rows.GetBoolean(2), $"{rows.GetString(0)}: not forced for its owner");
        }
        Assert.Equal(Tables.Order(), found); // a new table must be added here, and so get these checks
    }

    [Fact]
    public async Task The_roles_may_only_do_their_own_job()
    {
        await using var db = await postgres.DatabaseAsync();
        var store = new EventStore(db.Ingest);
        await store.StoreAsync([Messages.Event("STORE-001", "k1", offset: 0)], Ct);

        foreach (var table in Tables)
        {
            await AssertRefused(db.Ingest, $"UPDATE {table} SET store_id = 'STORE-002'");
            await AssertRefused(db.Ingest, $"DELETE FROM {table}");
            await AssertRefused(db.Reader, $"UPDATE {table} SET store_id = 'STORE-002'");
            await AssertRefused(db.Reader, $"DELETE FROM {table}");
        }
        await AssertRefused(db.Reader, """
            INSERT INTO rejected (kafka_topic, kafka_partition, kafka_offset, reason, message, message_sha256)
            VALUES ('t', 0, 0, 'r', '\x00', '\x00')
            """);
        await AssertRefused(db.Ingest, "CREATE TABLE sneaky (id int)");
        await AssertRefused(db.Ingest, "ALTER TABLE events DISABLE ROW LEVEL SECURITY");
        Assert.Equal(1, await db.CountAsync("events", "store_id = 'STORE-001'"));
    }

    [Fact]
    public async Task A_short_role_password_is_refused_before_anything_changes()
    {
        await using var db = await postgres.EmptyDatabaseAsync();
        await Assert.ThrowsAsync<ArgumentException>(() => Schema.MigrateAsync(db.Admin, "short", PostgresFixture.ReaderPassword, Ct));
        Assert.Null(await Scalar(db.Admin, "SELECT to_regclass('schema_version')"));
    }

    private static async Task AssertRefused(NpgsqlDataSource as_, string sql)
    {
        var e = await Assert.ThrowsAsync<PostgresException>(() => Execute(as_, sql));
        Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, e.SqlState);
    }

    internal static async Task Execute(NpgsqlDataSource db, string sql)
    {
        await using var command = db.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(Ct);
    }

    private static async Task<object?> Scalar(NpgsqlDataSource db, string sql)
    {
        await using var command = db.CreateCommand(sql);
        var value = await command.ExecuteScalarAsync(Ct);
        return value is DBNull ? null : value;
    }
}
