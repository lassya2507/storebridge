using System.Text;
using CloudService.Ingest;
using CloudService.Storage;
using EdgeAgent.Sending;
using EdgeAgent.Storage;
using Npgsql;
using Testcontainers.PostgreSql;

[assembly: AssemblyFixture(typeof(CloudService.Tests.PostgresFixture))]

namespace CloudService.Tests;

/// <summary>
/// One PostgreSQL container for the whole test run, from the image compose.yaml will pin (ADR 013);
/// each test gets a new database in it. Python equivalent: a session-scoped pytest fixture.
/// </summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    public const string Image = "postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328";
    public const string IngestPassword = "ingest-password-for-tests-only";
    public const string ReaderPassword = "reader-password-for-tests-only";

    // Roles belong to the whole server, so two databases migrating at once would race to create them.
    private static readonly SemaphoreSlim OneMigrationAtATime = new(1, 1);

    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder(Image).Build();

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    /// <summary>A new, empty database, not migrated.</summary>
    public async Task<TestDatabase> EmptyDatabaseAsync()
    {
        var name = "test_" + Guid.NewGuid().ToString("N");
        await using (var server = NpgsqlDataSource.Create(_container.GetConnectionString()))
        await using (var create = server.CreateCommand($"CREATE DATABASE {name}"))
        {
            await create.ExecuteNonQueryAsync();
        }
        string As(string user, string password) => new NpgsqlConnectionStringBuilder(_container.GetConnectionString())
        { Database = name, Username = user, Password = password }.ConnectionString;
        var admin = new NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Database = name }.ConnectionString;
        return new TestDatabase(admin, As(Schema.IngestRole, IngestPassword), As(Schema.ReaderRole, ReaderPassword));
    }

    /// <summary>A new database at this code's schema, with both roles' passwords set.</summary>
    public async Task<TestDatabase> DatabaseAsync()
    {
        var db = await EmptyDatabaseAsync();
        await MigrateAsync(db);
        return db;
    }

    public static async Task MigrateAsync(TestDatabase db)
    {
        await OneMigrationAtATime.WaitAsync();
        try
        {
            await Schema.MigrateAsync(db.Admin, IngestPassword, ReaderPassword, CancellationToken.None);
        }
        finally
        {
            OneMigrationAtATime.Release();
        }
    }
}

/// <summary>One test's database, with a connection pool for each login.</summary>
public sealed class TestDatabase(string admin, string ingest, string reader) : IAsyncDisposable
{
    /// <summary>The logins as connection strings, for a program under test that opens its own pool.</summary>
    public string IngestConnection => ingest;

    public string ReaderConnection => reader;

    public NpgsqlDataSource Admin { get; } = NpgsqlDataSource.Create(admin);
    public NpgsqlDataSource Ingest { get; } = NpgsqlDataSource.Create(ingest);
    public NpgsqlDataSource Reader { get; } = NpgsqlDataSource.Create(reader);

    public async ValueTask DisposeAsync()
    {
        await Admin.DisposeAsync();
        await Ingest.DisposeAsync();
        await Reader.DisposeAsync();
    }

    /// <summary>Rows in a table, counted as the admin (who passes row-level security).</summary>
    public async Task<long> CountAsync(string table, string where = "true")
    {
        await using var command = Admin.CreateCommand($"SELECT count(*) FROM {table} WHERE {where}");
        return (long)(await command.ExecuteScalarAsync())!;
    }
}

/// <summary>Messages as the edge agent makes them: its own envelope code, so the two cannot drift apart.</summary>
public static class Messages
{
    public const string Topic = "store-events";
    public const string StoredAt = "2026-11-29T06:22:13.9959660+00:00";

    public static string Reading(string storeId, string key, decimal value = 3.10m) =>
        $$"""{"IdempotencyKey":"{{key}}","StoreId":"{{storeId}}","AssetId":"COOLER-01","Metric":"air_temperature_c","Value":{{value}},"OccurredAtUtc":"2026-11-23T12:04:00+00:00","SourceFile":"cooler_{{storeId}}_COOLER-01.csv","SourceRow":1}""";

    /// <summary>One cooler reading, enveloped by <see cref="OutboxSender.Envelope"/>, at a Kafka position.</summary>
    public static KafkaMessage Event(string storeId, string key, long offset, int partition = 0, string? payload = null) =>
        Raw(storeId, OutboxSender.Envelope(new OutboxEvent(offset + 1, key, "Cooler", "SensorReading",
            $"cooler_{storeId}_COOLER-01.csv", payload ?? Reading(storeId, key), StoredAt), storeId), offset, partition);

    public static KafkaMessage Raw(string? kafkaKey, byte[]? value, long offset, int partition = 0) =>
        new(Topic, partition, offset, kafkaKey is null ? null : Encoding.UTF8.GetBytes(kafkaKey), value);

    public static KafkaMessage Raw(string? kafkaKey, string value, long offset, int partition = 0) =>
        Raw(kafkaKey, Encoding.UTF8.GetBytes(value), offset, partition);
}
