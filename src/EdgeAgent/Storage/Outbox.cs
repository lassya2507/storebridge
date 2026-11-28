using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using EdgeAgent.Csv;
using EdgeAgent.FileDrop;
using Microsoft.Data.Sqlite;

namespace EdgeAgent.Storage;

/// <summary>
/// The agent's one store: a SQLite database, <c>outbox.db</c>, in its state folder. Every event a
/// connector reads waits here until it is sent (item 4b), next to what each connector has done:
/// the file ledgers and the API sync state.
/// </summary>
/// <remarks>
/// Each read is one transaction: its events and the mark that says it is done are committed
/// together, so after a crash there is either both or neither. Every event's idempotency key is
/// unique, so the database itself refuses a repeat. Commits are durable: WAL (write-ahead log)
/// mode with synchronous=FULL, which SQLite documents as durable across a power loss, and only on
/// a disk the operating system calls local. One
/// connection, used under a lock: the connectors poll on different threads, and SQLite takes one
/// writer at a time anyway. Python equivalent: <c>sqlite3</c> with <c>with con:</c> around each read.
/// </remarks>
public sealed class Outbox : IDisposable
{
    public const string FileName = "outbox.db";

    /// <summary>Held while an agent runs, so a second agent on the same state folder fails at startup.</summary>
    public const string LockFileName = "agent.lock";

    /// <summary>The tables' version, kept in <c>PRAGMA user_version</c>. Changing them means a new version and a migration.</summary>
    public const int SchemaVersion = 1;

    private const string Schema = """
        CREATE TABLE events (
            seq        INTEGER PRIMARY KEY,  -- arrival order, across every connector
            key        TEXT NOT NULL UNIQUE, -- the idempotency key: a repeat is refused
            connector  TEXT NOT NULL,        -- POS, Cooler, Scheduling
            type       TEXT NOT NULL,        -- PosLine, SensorReading, Shift, Quarantined, Resolved
            source     TEXT NOT NULL,        -- the file name, or the API it came from
            payload    TEXT NOT NULL,        -- the event as JSON
            stored_at  TEXT NOT NULL         -- UTC, ISO 8601
        ) STRICT;
        CREATE TABLE files (                 -- the file ledgers: what each connector did with each file
            seq        INTEGER PRIMARY KEY,
            connector  TEXT NOT NULL,
            path       TEXT NOT NULL,
            outcome    TEXT NOT NULL,
            entry      TEXT NOT NULL         -- the whole ledger entry as JSON
        ) STRICT;
        CREATE TABLE connector_state (       -- an API connector's sync state, replaced with each page
            connector  TEXT PRIMARY KEY,
            state      TEXT NOT NULL
        ) STRICT;
        """;

    private static readonly JsonSerializerOptions LedgerJson = new() { Converters = { new JsonStringEnumConverter() } };

    private readonly FileStream _lock;
    private readonly SqliteConnection _connection;
    private readonly string _storeId;
    private readonly TimeProvider _time;
    private readonly object _gate = new();

    /// <param name="storeId">This store: part of the keys the outbox makes itself, and of every event it makes.</param>
    /// <param name="probeDisk">Says what disk a folder is on. Null, the default, asks the operating system; tests pass their own.</param>
    public Outbox(string stateFolder, string storeId, TimeProvider time, ILogger logger,
        Func<string, (string Format, DriveType Kind)>? probeDisk = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stateFolder);
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentNullException.ThrowIfNull(logger);
        _storeId = storeId;
        _time = time ?? throw new ArgumentNullException(nameof(time));
        Directory.CreateDirectory(stateFolder);

        // SQLite needs a local disk, so this comes before anything is written: on a network share its
        // file locking "is buggy in many network filesystem implementations" and the database can be
        // corrupted (https://www.sqlite.org/whentouse.html), and in memory the outbox is gone after a
        // restart. Only a disk the operating system calls fixed is accepted, so a filesystem .NET does
        // not recognise is refused too (sshfs shows up as "fuse.sshfs").
        var disk = (probeDisk ?? ProbeDisk)(stateFolder);
        if (disk.Kind != DriveType.Fixed)
            throw new InvalidOperationException(
                $"The state folder {stateFolder} is on {disk.Format} ({disk.Kind}), which the operating system " +
                "does not report as a local disk. SQLite needs one: on a network share its file locking is " +
                "unreliable and the database can be corrupted, and in memory the outbox would be gone after " +
                "a restart. Move the state folder to a local disk.");

        // A lock file of its own, not a handle on the database: SQLite's locks are POSIX locks,
        // which the operating system drops when any other handle on the same file is closed.
        _lock = new FileStream(Path.Combine(stateFolder, LockFileName), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        try
        {
            // No pooling: disposing the connection really closes the file, and the last connection
            // to close folds the write-ahead log back into the database.
            _connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = Path.Combine(stateFolder, FileName),
                Pooling = false,
            }.ToString());
            _connection.Open();
            var journal = Scalar("PRAGMA journal_mode = WAL"); // kept in the file: every later open is WAL too
            // FULL is this build's default (its compile options say DEFAULT_WAL_SYNCHRONOUS=2); set it
            // anyway, so another SQLite build cannot quietly make commits less durable.
            Execute("PRAGMA synchronous = FULL");
            Execute("PRAGMA temp_store = MEMORY"); // the image's filesystem is read-only
            CreateOrCheckSchema();

            // Read back from SQLite, not what was asked for: the log shows what the store PC really does.
            logger.LogInformation(
                "Outbox {File}: SQLite {Version}, journal {Journal}, synchronous {Synchronous}, on {Disk} ({DiskKind}), {Events} events stored",
                FileName, Scalar("SELECT sqlite_version()"), journal, SynchronousName(Scalar("PRAGMA synchronous")),
                disk.Format, disk.Kind, Scalar("SELECT count(*) FROM events"));
        }
        catch
        {
            _connection?.Dispose();
            _lock.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The folder's filesystem, and what kind of disk the operating system says it is: from
    /// <c>/proc/self/mountinfo</c> on Linux, <c>statfs</c> on macOS, <c>GetDriveType</c> on Windows.
    /// .NET 10's list: ext4, xfs, btrfs, zfs, overlay and APFS are Fixed; NFS, SMB/CIFS, 9p and plain
    /// FUSE are Network; tmpfs is Ram. Python: <c>psutil.disk_partitions()</c> gives each mount's type.
    /// </summary>
    private static (string Format, DriveType Kind) ProbeDisk(string folder)
    {
        var drive = new DriveInfo(folder);
        return (drive.DriveFormat, drive.DriveType);
    }

    /// <summary>
    /// Saves what a file-drop connector did with one file: its ledger entry, and its events if it
    /// was read. One transaction: on disk when this returns, or nothing saved and it throws.
    /// </summary>
    public void SaveFileRead<T>(string connector, LedgerEntry entry, SourceRead<T>? read) where T : IRecord
    {
        ArgumentNullException.ThrowIfNull(entry);
        InTransaction(tx =>
        {
            if (read is not null) AddEvents(tx, connector, read, entry.Sha256);
            AddLedgerEntry(tx, connector, entry);
        });
    }

    /// <summary>
    /// Saves an API connector's sync state and, if a page came with it, the page's events. One
    /// transaction, so the state never moves past a page that was not stored.
    /// </summary>
    public void SaveSync<T>(string connector, string state, SourceRead<T>? page) where T : IRecord
    {
        InTransaction(tx =>
        {
            if (page is not null) AddEvents(tx, connector, page, fingerprint: null);
            SetState(tx, connector, state);
        });
    }

    /// <summary>A connector's ledger entries, oldest first.</summary>
    public IReadOnlyList<LedgerEntry> LedgerEntries(string connector)
    {
        lock (_gate)
        {
            using var select = Command("SELECT entry FROM files WHERE connector = $connector ORDER BY seq");
            select.Parameters.AddWithValue("$connector", connector);
            using var reader = select.ExecuteReader();
            var entries = new List<LedgerEntry>();
            while (reader.Read())
            {
                entries.Add(JsonSerializer.Deserialize<LedgerEntry>(reader.GetString(0), LedgerJson)
                    ?? throw new InvalidDataException($"{FileName}: a ledger entry of {connector} is null"));
            }
            return entries;
        }
    }

    /// <summary>A connector's saved state, as the JSON it saved; null if it has saved none.</summary>
    public string? LoadState(string connector)
    {
        lock (_gate)
        {
            using var select = Command("SELECT state FROM connector_state WHERE connector = $connector");
            select.Parameters.AddWithValue("$connector", connector);
            return select.ExecuteScalar() as string;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _connection.Dispose();
            _lock.Dispose();
        }
    }

    private void InTransaction(Action<SqliteTransaction> work)
    {
        lock (_gate)
        {
            // Python equivalent: `with con:`. Leaving without Commit (an exception) rolls it all back.
            using var tx = _connection.BeginTransaction();
            work(tx);
            tx.Commit();
        }
    }

    private void AddEvents<T>(SqliteTransaction tx, string connector, SourceRead<T> read, string? fingerprint) where T : IRecord
    {
        // The file name, not the agent's path to it: nobody outside the store PC needs its folders.
        var source = Path.GetFileName(read.Source);
        // Only a repeated key is skipped. INSERT OR IGNORE would also skip a row that broke any other
        // rule of the table, and that row would vanish without a trace.
        using var insert = Command("""
            INSERT INTO events (key, connector, type, source, payload, stored_at)
            VALUES ($key, $connector, $type, $source, $payload, $stored_at)
            ON CONFLICT (key) DO NOTHING
            """, tx);
        var key = insert.Parameters.Add("$key", SqliteType.Text);
        var type = insert.Parameters.Add("$type", SqliteType.Text);
        var payload = insert.Parameters.Add("$payload", SqliteType.Text);
        insert.Parameters.AddWithValue("$connector", connector);
        insert.Parameters.AddWithValue("$source", source);
        insert.Parameters.AddWithValue("$stored_at", _time.GetUtcNow().ToString("O", CultureInfo.InvariantCulture));

        void Insert(string eventKey, string eventType, string json)
        {
            (key.Value, type.Value, payload.Value) = (eventKey, eventType, json);
            insert.ExecuteNonQuery();
        }

        foreach (var record in read.Records)
        {
            Insert(record.IdempotencyKey, typeof(T).Name, JsonSerializer.Serialize(record));
        }
        foreach (var row in read.Quarantined)
        {
            Insert(row.Key, "Quarantined", JsonSerializer.Serialize(new QuarantinedEvent(_storeId, source, row.Row, row.Reason, row.Content)));
        }
        if (read.ResolvedCutOffRow is { } resolved)
        {
            // Keyed by the file's fingerprint too: the same row of a later export under the same name
            // is a new resolution, not a repeat of this one.
            var resolvedKey = CsvFile.Sha256Hex(CsvFile.LengthPrefixed(
                _storeId, source, resolved.ToString(CultureInfo.InvariantCulture), "resolved", fingerprint ?? ""));
            Insert(resolvedKey, "Resolved", JsonSerializer.Serialize(
                new ResolvedEvent(_storeId, source, resolved, FileDropConnector.UnterminatedReason)));
        }
    }

    private void AddLedgerEntry(SqliteTransaction tx, string connector, LedgerEntry entry)
    {
        using var insert = Command("INSERT INTO files (connector, path, outcome, entry) VALUES ($connector, $path, $outcome, $entry)", tx);
        insert.Parameters.AddWithValue("$connector", connector);
        insert.Parameters.AddWithValue("$path", entry.Path);
        insert.Parameters.AddWithValue("$outcome", entry.Outcome.ToString());
        insert.Parameters.AddWithValue("$entry", JsonSerializer.Serialize(entry, LedgerJson));
        insert.ExecuteNonQuery();
    }

    private void SetState(SqliteTransaction tx, string connector, string state)
    {
        using var upsert = Command("""
            INSERT INTO connector_state (connector, state) VALUES ($connector, $state)
            ON CONFLICT (connector) DO UPDATE SET state = excluded.state
            """, tx);
        upsert.Parameters.AddWithValue("$connector", connector);
        upsert.Parameters.AddWithValue("$state", state);
        upsert.ExecuteNonQuery();
    }

    private void CreateOrCheckSchema()
    {
        using var tx = _connection.BeginTransaction();
        var version = Convert.ToInt32(Scalar("PRAGMA user_version", tx), CultureInfo.InvariantCulture);
        if (version > SchemaVersion)
        {
            // Fail closed: tables this agent does not know could be misread, or damaged by its writes.
            throw new InvalidOperationException(
                $"{FileName} was written by a newer agent (schema version {version}; this one knows up to {SchemaVersion})");
        }
        if (version == 0)
        {
            Execute(Schema, tx);
            Execute($"PRAGMA user_version = {SchemaVersion}", tx);
        }
        tx.Commit();
    }

    private SqliteCommand Command(string sql, SqliteTransaction? tx = null)
    {
        var command = _connection.CreateCommand();
        command.CommandText = sql;
        command.Transaction = tx;
        return command;
    }

    private object? Scalar(string sql, SqliteTransaction? tx = null)
    {
        using var command = Command(sql, tx);
        return command.ExecuteScalar();
    }

    private void Execute(string sql, SqliteTransaction? tx = null)
    {
        using var command = Command(sql, tx);
        command.ExecuteNonQuery();
    }

    private static string SynchronousName(object? level) => Convert.ToInt64(level, CultureInfo.InvariantCulture) switch
    {
        0 => "OFF",
        1 => "NORMAL",
        2 => "FULL",
        3 => "EXTRA",
        var other => other.ToString(CultureInfo.InvariantCulture),
    };

    /// <summary>A row that could not be trusted, as stored and sent: what the source wrote, and why.</summary>
    private sealed record QuarantinedEvent(string StoreId, string Source, int Row, string Reason, string Content);

    /// <summary>A row quarantined as cut off that a later read of the same file found complete.</summary>
    private sealed record ResolvedEvent(string StoreId, string Source, int Row, string Reason);
}

/// <summary>One file-drop connector's part of the outbox: its ledger entries and its events.</summary>
public sealed class OutboxFileStore<T> : IFileStore<T> where T : IRecord
{
    private readonly Outbox _outbox;
    private readonly string _connector;

    public OutboxFileStore(Outbox outbox, string connector)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connector);
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _connector = connector;
    }

    public IReadOnlyList<LedgerEntry> LedgerEntries() => _outbox.LedgerEntries(_connector);

    public void Save(LedgerEntry entry, SourceRead<T>? read) => _outbox.SaveFileRead(_connector, entry, read);
}

/// <summary>One API connector's part of the outbox: its sync state and its events.</summary>
public sealed class OutboxSyncStore<T> : ISyncStore<T> where T : IRecord
{
    private readonly Outbox _outbox;
    private readonly string _connector;

    public OutboxSyncStore(Outbox outbox, string connector)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connector);
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _connector = connector;
    }

    public string? LoadState() => _outbox.LoadState(_connector);

    public void Save(string state, SourceRead<T>? page) => _outbox.SaveSync(_connector, state, page);
}
