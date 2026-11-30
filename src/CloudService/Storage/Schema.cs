using System.Reflection;
using System.Text.RegularExpressions;
using Npgsql;

namespace CloudService.Storage;

/// <summary>
/// The database's schema: numbered SQL files shipped inside the program (<c>Storage/Schema/</c>),
/// applied in order and recorded in <c>schema_version</c>. Python equivalent: a minimal Alembic.
/// </summary>
public static partial class Schema
{
    /// <summary>The newest version this code knows. The service refuses any other.</summary>
    public const int Version = 2;

    public const string IngestRole = "storebridge_ingest";
    public const string ReaderRole = "storebridge_reader";
    public const int MinPasswordLength = 16;

    // Any number, the same for every migrator: two migrators at once take turns on it.
    private const long MigrationLock = 4_613_013;

    /// <summary>
    /// Applies every migration newer than the database's, then sets both roles' passwords, in one
    /// transaction: all of it or none of it. Run as the database's admin, by <c>CloudService migrate</c>.
    /// </summary>
    /// <exception cref="InvalidOperationException">The database's schema is newer than this code's.</exception>
    public static async Task MigrateAsync(NpgsqlDataSource admin, string ingestPassword, string readerPassword, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(admin);
        RequireStrong(ingestPassword, IngestRole);
        RequireStrong(readerPassword, ReaderRole);

        await using var connection = await admin.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(ct).ConfigureAwait(false);
        await Execute(connection, "SELECT pg_advisory_xact_lock($1)", ct, MigrationLock).ConfigureAwait(false);
        await Execute(connection, """
            CREATE TABLE IF NOT EXISTS schema_version (
              version    integer     PRIMARY KEY,
              name       text        NOT NULL,
              applied_at timestamptz NOT NULL DEFAULT now())
            """, ct).ConfigureAwait(false);

        var current = await CurrentAsync(connection, ct).ConfigureAwait(false);
        if (current > Version)
        {
            throw new InvalidOperationException($"the database's schema is version {current}, newer than this service's {Version}; refusing to change it");
        }
        foreach (var (version, name, sql) in Files().Where(f => f.Version > current))
        {
            await Execute(connection, sql, ct).ConfigureAwait(false);
            await Execute(connection, "INSERT INTO schema_version (version, name) VALUES ($1, $2)", ct, version, name).ConfigureAwait(false);
        }

        // A role statement takes no parameters, so the password goes in as a setting for this
        // transaction only, and PostgreSQL quotes it itself (%L). It never becomes part of the SQL text.
        await SetPassword(connection, IngestRole, ingestPassword, ct).ConfigureAwait(false);
        await SetPassword(connection, ReaderRole, readerPassword, ct).ConfigureAwait(false);
        await transaction.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Stops the service before it reads or writes a row if it logged in as a role that passes
    /// row-level security, or the database is not at this code's schema.
    /// </summary>
    /// <exception cref="InvalidOperationException">A superuser or BYPASSRLS login, or the schema is missing, older or newer.</exception>
    public static Task RequireReadyAsync(NpgsqlDataSource db, CancellationToken ct) => RequireReadyAsync(db, null, ct);

    /// <summary>As above, and the login must be <paramref name="role"/> when one is given: the dashboard requires <see cref="ReaderRole"/>.</summary>
    /// <exception cref="InvalidOperationException">Logged in as another role, as one that passes row-level security, or the schema is not this code's.</exception>
    public static async Task RequireReadyAsync(NpgsqlDataSource db, string? role, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(db);
        await using var connection = await db.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using (var login = new NpgsqlCommand("SELECT current_user::text, coalesce((SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user), false)", connection))
        await using (var row = await login.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            await row.ReadAsync(ct).ConfigureAwait(false);
            if (row.GetBoolean(1))
            {
                throw new InvalidOperationException($"logged in as {row.GetString(0)}, which passes row-level security; use {IngestRole} or {ReaderRole}");
            }
            if (role is not null && row.GetString(0) != role)
            {
                throw new InvalidOperationException($"logged in as {row.GetString(0)}; this command must log in as {role}");
            }
        }
        int found;
        try
        {
            found = await CurrentAsync(connection, ct).ConfigureAwait(false);
        }
        catch (PostgresException e) when (e.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            found = 0;
        }
        if (found != Version)
        {
            throw new InvalidOperationException($"the database's schema is version {found}, this service needs {Version}: run `CloudService migrate` first");
        }
    }

    /// <summary>The migration files, in order. A gap or a repeat in the numbering is a build mistake, so it throws.</summary>
    public static IReadOnlyList<(int Version, string Name, string Sql)> Files()
    {
        var assembly = typeof(Schema).Assembly;
        var files = assembly.GetManifestResourceNames()
            .Select(n => (Resource: n, Match: FileName().Match(n)))
            .Where(f => f.Match.Success)
            .Select(f => (Version: int.Parse(f.Match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture),
                          Name: f.Match.Groups[2].Value, Sql: Read(assembly, f.Resource)))
            .OrderBy(f => f.Version)
            .ToList();
        for (var i = 0; i < files.Count; i++)
        {
            if (files[i].Version != i + 1)
            {
                throw new InvalidOperationException($"schema file {files[i].Version:000} found where {i + 1:000} was expected");
            }
        }
        if (files.Count != Version)
        {
            throw new InvalidOperationException($"{files.Count} schema files, but Schema.Version is {Version}");
        }
        return files;
    }

    private static async Task<int> CurrentAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT coalesce(max(version), 0) FROM schema_version", connection);
        return (int)(await command.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
    }

    private static async Task SetPassword(NpgsqlConnection connection, string role, string password, CancellationToken ct)
    {
        await Execute(connection, "SELECT set_config('storebridge.new_password', $1, true)", ct, password).ConfigureAwait(false);
        await Execute(connection, "SELECT set_config('storebridge.role', $1, true)", ct, role).ConfigureAwait(false);
        await Execute(connection, """
            DO $$ BEGIN
              EXECUTE format('ALTER ROLE %I LOGIN PASSWORD %L',
                             current_setting('storebridge.role'), current_setting('storebridge.new_password'));
            END $$
            """, ct).ConfigureAwait(false);
        await Execute(connection, "SELECT set_config('storebridge.new_password', '', true)", ct).ConfigureAwait(false);
    }

    private static void RequireStrong(string password, string role)
    {
        if (string.IsNullOrEmpty(password) || password.Length < MinPasswordLength)
        {
            throw new ArgumentException($"the password for {role} must be at least {MinPasswordLength} characters");
        }
    }

    private static async Task Execute(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static string Read(Assembly assembly, string resource)
    {
        using var reader = new StreamReader(assembly.GetManifestResourceStream(resource)!);
        return reader.ReadToEnd();
    }

    [GeneratedRegex(@"^Schema/(\d{3})_([a-z0-9_]+)\.sql$")]
    private static partial Regex FileName();
}

/// <summary>Scopes a transaction to one store, for the reader role's row-level security.</summary>
public static class StoreScope
{
    /// <summary>
    /// Until <paramref name="transaction"/> ends, the reader role sees only <paramref name="storeId"/>'s
    /// rows. Local to the transaction (<c>set_config(…, true)</c>), so a pooled connection carries no
    /// store into the next one.
    /// </summary>
    public static async Task EnterAsync(NpgsqlTransaction transaction, string storeId, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        await using var command = new NpgsqlCommand("SELECT set_config('storebridge.store_id', $1, true)", transaction.Connection, transaction);
        command.Parameters.Add(new NpgsqlParameter { Value = storeId });
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }
}
