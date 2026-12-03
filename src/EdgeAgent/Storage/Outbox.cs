using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using EdgeAgent.Csv;
using EdgeAgent.FileDrop;
using Microsoft.Data.Sqlite;

namespace EdgeAgent.Storage;

/// <summary>An event as stored, read back for sending.</summary>
/// <param name="Seq">Arrival order, across every connector.</param>
/// <param name="StoredAt">UTC, ISO 8601, as stored.</param>
/// <param name="Trace">The span that read it, as a W3C <c>traceparent</c> (ADR 020); null if none was recording.</param>
public sealed record OutboxEvent(long Seq, string Key, string Connector, string Type, string Source, string Payload, string StoredAt, string? Trace = null);

/// <summary>An event the agent will never send, and why. <paramref name="Bytes"/> is the size of its message.</summary>
public sealed record DeadLetter(OutboxEvent Event, string Reason, int Bytes);

/// <summary>What waits at the store: events not yet sent, dead letters, and when the oldest waiting event was stored (null if none).</summary>
public sealed record Backlog(long Pending, long Dead, string? OldestStoredAt);

/// <summary>
/// The agent's one store: a SQLite database, <c>outbox.db</c>, in its state folder. Every event a
/// connector reads waits here until Kafka has acknowledged it, next to what each connector has done:
/// the file ledgers and the API sync state.
/// </summary>
/// <remarks>
/// Each read is one transaction: its events and the mark that says it is done are committed
/// together, so after a crash there is either both or neither. Every event's idempotency key is
/// unique, so the database itself refuses a repeat. Commits are durable: WAL (write-ahead log)
/// mode with synchronous=FULL, which SQLite documents as durable across a power loss, and only on
/// a disk the operating system calls local. One connection, used under a lock: the connectors and
/// the sender run on different threads, and SQLite takes one writer at a time anyway. Python
/// equivalent: <c>sqlite3</c> with <c>with con:</c> around each read.
/// </remarks>
public sealed class Outbox : IDisposable
{
    public const string FileName = "outbox.db";

    /// <summary>Held while an agent runs, so a second agent on the same state folder fails at startup.</summary>
    public const string LockFileName = "agent.lock";

    /// <summary>The type of the notice stored for each dead letter, so the cloud hears about it.</summary>
    public const string DeadLetteredType = "DeadLettered";

    /// <summary>The type of the event sent for every file recorded in the ledger (ADR 014).</summary>
    public const string FileReceivedType = "FileReceived";

    /// <summary>
    /// The most characters of quarantined content in one event. JSON writes a character as at most 6
    /// bytes, so a part stays under 600 KB and fits in one Kafka message (1,000,000 bytes) with room
    /// for the rest. Longer content is stored as numbered parts in the same transaction (ADR 012).
    /// </summary>
    public const int MaxPartChars = 100_000;

    /// <summary>
    /// The tables, one version per step, the version kept in <c>PRAGMA user_version</c>. A new outbox
    /// runs every step and an older one the steps it has not had. A change to the tables is a new
    /// step, never an edit to an old one. Python equivalent: one Alembic migration per version.
    /// </summary>
    private static readonly string[] Migrations =
    [
        // 1: the events, the file ledgers and the API sync state (item 4a).
        """
        CREATE TABLE events (
            seq        INTEGER PRIMARY KEY,  -- arrival order, across every connector
            key        TEXT NOT NULL UNIQUE, -- the idempotency key: a repeat is refused
            connector  TEXT NOT NULL,        -- POS, Cooler, Scheduling
            type       TEXT NOT NULL,        -- PosLine, SensorReading, Shift, Quarantined, Resolved, DeadLettered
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
        """,
        // 2: sending (item 4b). Unsent means neither sent nor dead; the index keeps finding those
        // cheap however many sent events the table holds.
        """
        ALTER TABLE events ADD COLUMN sent_at TEXT;      -- UTC, when Kafka acknowledged it; null until then
        ALTER TABLE events ADD COLUMN dead_reason TEXT;  -- why it will never be sent; null unless dead-lettered
        CREATE INDEX events_unsent ON events (seq) WHERE sent_at IS NULL AND dead_reason IS NULL;
        """,
        // 3: the database itself keeps what the code already does (2026-12-02): an event's key and
        // content never change once stored, so the cloud's copy can always be checked against it, and
        // an event Kafka has not acknowledged is never deleted. Only sent_at and dead_reason change.
        """
        CREATE TRIGGER events_fixed BEFORE UPDATE OF seq, key, connector, type, source, payload, stored_at ON events
        BEGIN SELECT RAISE(ABORT, 'outbox: an event''s key and content never change once stored'); END;
        CREATE TRIGGER events_kept BEFORE DELETE ON events WHEN OLD.sent_at IS NULL AND OLD.dead_reason IS NULL
        BEGIN SELECT RAISE(ABORT, 'outbox: an event is never deleted before Kafka has acknowledged it'); END;
        """,
        // 4: each event's place in its trace (ADR 020): the span that read it, kept like its content.
        """
        ALTER TABLE events ADD COLUMN trace TEXT;  -- W3C traceparent of the read; null if none was recording
        DROP TRIGGER events_fixed;
        CREATE TRIGGER events_fixed BEFORE UPDATE OF seq, key, connector, type, source, payload, stored_at, trace ON events
        BEGIN SELECT RAISE(ABORT, 'outbox: an event''s key and content never change once stored'); END;
        """,
    ];

    private const string UnsentRows = "sent_at IS NULL AND dead_reason IS NULL";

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
            var found = CreateOrUpgradeSchema();
            if (found is > 0 && found < SchemaVersion)
            {
                logger.LogInformation("Outbox {File}: upgraded from schema version {From} to {To}", FileName, found, SchemaVersion);
            }

            // Read back from SQLite, not what was asked for: the log shows what the store PC really does.
            logger.LogInformation(
                "Outbox {File}: SQLite {Version}, journal {Journal}, synchronous {Synchronous}, on {Disk} ({DiskKind}), {Events} events stored, {Pending} waiting to be sent",
                FileName, Scalar("SELECT sqlite_version()"), journal, SynchronousName(Scalar("PRAGMA synchronous")),
                disk.Format, disk.Kind, Scalar("SELECT count(*) FROM events"), Scalar($"SELECT count(*) FROM events WHERE {UnsentRows}"));
        }
        catch
        {
            _connection?.Dispose();
            _lock.Dispose();
            throw;
        }
    }

    /// <summary>The version this agent writes. An outbox from a newer agent is refused.</summary>
    public static int SchemaVersion => Migrations.Length;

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
    /// Saves what a file-drop connector did with one file: its ledger entry, its events if it was
    /// read, and a <see cref="FileReceivedType"/> event saying the file came and what became of it.
    /// One transaction: on disk when this returns, or nothing saved and it throws.
    /// </summary>
    public void SaveFileRead<T>(string connector, LedgerEntry entry, SourceRead<T>? read) where T : IRecord
    {
        ArgumentNullException.ThrowIfNull(entry);
        InTransaction(tx =>
        {
            if (read is not null) AddEvents(tx, connector, read, entry.Sha256);
            AddLedgerEntry(tx, connector, entry);
            AddFileReceived(tx, connector, entry, read);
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

    /// <summary>The oldest events that are neither sent nor dead-lettered, in arrival order.</summary>
    public IReadOnlyList<OutboxEvent> Unsent(int limit)
    {
        lock (_gate)
        {
            using var select = Command($"""
                SELECT seq, key, connector, type, source, payload, stored_at, trace FROM events
                WHERE {UnsentRows} ORDER BY seq LIMIT $limit
                """);
            select.Parameters.AddWithValue("$limit", limit);
            using var reader = select.ExecuteReader();
            var events = new List<OutboxEvent>();
            while (reader.Read())
            {
                events.Add(new OutboxEvent(reader.GetInt64(0), reader.GetString(1), reader.GetString(2), reader.GetString(3),
                    reader.GetString(4), reader.GetString(5), reader.GetString(6), reader.IsDBNull(7) ? null : reader.GetString(7)));
            }
            return events;
        }
    }

    /// <summary>Events waiting to be sent: the outbox's depth.</summary>
    /// <summary>What waits to be sent, read in one statement so the three agree.</summary>
    public Backlog Waiting()
    {
        lock (_gate)
        {
            using var command = Command(
                $"SELECT count(*) FILTER (WHERE {UnsentRows}), count(dead_reason), min(stored_at) FILTER (WHERE {UnsentRows}) FROM events");
            using var row = command.ExecuteReader();
            row.Read();
            return new Backlog(row.GetInt64(0), row.GetInt64(1), row.IsDBNull(2) ? null : row.GetString(2));
        }
    }

    public long Pending()
    {
        lock (_gate)
        {
            return Convert.ToInt64(Scalar($"SELECT count(*) FROM events WHERE {UnsentRows}"), CultureInfo.InvariantCulture);
        }
    }

    /// <summary>
    /// Records what became of a batch, in one transaction. The events Kafka acknowledged are marked
    /// sent. Each dead letter keeps its reason and gets a notice event, sent like any other, so the
    /// cloud hears about it; the notice carries no content.
    /// </summary>
    public void RecordBatch(IReadOnlyCollection<long> sent, IReadOnlyCollection<DeadLetter> dead)
    {
        ArgumentNullException.ThrowIfNull(sent);
        ArgumentNullException.ThrowIfNull(dead);
        if (sent.Count == 0 && dead.Count == 0)
        {
            return;
        }
        InTransaction(tx =>
        {
            using var markSent = Command("UPDATE events SET sent_at = $now WHERE seq = $seq", tx);
            markSent.Parameters.AddWithValue("$now", Now());
            var sentSeq = markSent.Parameters.Add("$seq", SqliteType.Integer);
            foreach (var seq in sent)
            {
                sentSeq.Value = seq;
                markSent.ExecuteNonQuery();
            }

            using var markDead = Command("UPDATE events SET dead_reason = $reason WHERE seq = $seq", tx);
            var (deadReason, deadSeq) = (markDead.Parameters.Add("$reason", SqliteType.Text), markDead.Parameters.Add("$seq", SqliteType.Integer));
            using var notices = new EventInsert(_connection, tx, Now());
            foreach (var (e, reason, bytes) in dead)
            {
                (deadReason.Value, deadSeq.Value) = (reason, e.Seq);
                markDead.ExecuteNonQuery();
                if (e.Type != DeadLetteredType) // a notice that cannot be sent gets no notice of its own
                {
                    notices.Add(CsvFile.Sha256Hex(CsvFile.LengthPrefixed(_storeId, "dead-lettered", e.Key)), e.Connector,
                        DeadLetteredType, e.Source, JsonSerializer.Serialize(new DeadLetteredEvent(_storeId, e.Key, e.Type, bytes, reason)));
                }
            }
        });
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
        using var insert = new EventInsert(_connection, tx, Now());

        foreach (var record in read.Records)
        {
            insert.Add(record.IdempotencyKey, connector, typeof(T).Name, source, JsonSerializer.Serialize(record));
        }
        foreach (var row in read.Quarantined)
        {
            // Never cut: big content goes in numbered parts, and the hash of the whole lets the cloud
            // check that it joined every part (ADR 012). Content of one part keeps the row's own key.
            var parts = Parts(row.Content);
            var hash = CsvFile.Sha256Hex(row.Content);
            for (var part = 1; part <= parts.Count; part++)
            {
                var key = parts.Count == 1 ? row.Key
                    : CsvFile.Sha256Hex(CsvFile.LengthPrefixed(row.Key, "part", part.ToString(CultureInfo.InvariantCulture)));
                insert.Add(key, connector, "Quarantined", source, JsonSerializer.Serialize(new QuarantinedEvent(
                    _storeId, source, row.Row, row.Reason, parts[part - 1], part, parts.Count, row.Key, hash)));
            }
        }
        if (read.ResolvedCutOffRow is { } resolved)
        {
            // Keyed by the file's fingerprint too: the same row of a later export under the same name
            // is a new resolution, not a repeat of this one.
            var resolvedKey = CsvFile.Sha256Hex(CsvFile.LengthPrefixed(
                _storeId, source, resolved.ToString(CultureInfo.InvariantCulture), "resolved", fingerprint ?? ""));
            insert.Add(resolvedKey, connector, "Resolved", source, JsonSerializer.Serialize(
                new ResolvedEvent(_storeId, source, resolved, FileDropConnector.UnterminatedReason)));
        }
    }

    /// <summary>
    /// Content in parts of at most <see cref="MaxPartChars"/>. A character beyond the first 65,536 is
    /// two UTF-16 units in a C# string, and a part never ends between them. (A Python str is code
    /// points, so slicing it cannot split a character.)
    /// </summary>
    private static List<string> Parts(string content)
    {
        var parts = new List<string>();
        for (var start = 0; start < content.Length || parts.Count == 0;)
        {
            var length = Math.Min(MaxPartChars, content.Length - start);
            if (start + length < content.Length && char.IsHighSurrogate(content[start + length - 1]))
            {
                length--;
            }
            parts.Add(content.Substring(start, length));
            start += length;
        }
        return parts;
    }

    /// <summary>
    /// Every ledger entry is also sent, so the cloud can tell an export with no rows from one that
    /// never came (ADR 014). Counts only. Keyed by what identifies this entry, so a file retried after
    /// a restart (too large, refused, empty, rejected) finds its own key and adds nothing.
    /// </summary>
    private void AddFileReceived<T>(SqliteTransaction tx, string connector, LedgerEntry entry, SourceRead<T>? read) where T : IRecord
    {
        var source = Path.GetFileName(entry.Path);
        var lastWrite = entry.LastWriteUtc.ToString("O", CultureInfo.InvariantCulture);
        var key = CsvFile.Sha256Hex(CsvFile.LengthPrefixed(_storeId, "file-received", connector, source,
            entry.SizeBytes.ToString(CultureInfo.InvariantCulture), lastWrite, entry.Sha256 ?? "", entry.Outcome.ToString()));
        using var insert = new EventInsert(_connection, tx, Now());
        insert.Add(key, connector, FileReceivedType, source, JsonSerializer.Serialize(new FileReceivedEvent(
            _storeId, source, entry.Outcome.ToString(), read?.Records.Count ?? 0, read?.Quarantined.Count ?? 0,
            entry.SizeBytes, entry.LastWriteUtc, entry.IsFinal ? null : Shorten(entry.Detail))));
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

    /// <summary>Runs the steps this outbox has not had, in one transaction. Returns the version it had.</summary>
    private int CreateOrUpgradeSchema()
    {
        using var tx = _connection.BeginTransaction();
        var version = Convert.ToInt32(Scalar("PRAGMA user_version", tx), CultureInfo.InvariantCulture);
        if (version > SchemaVersion)
        {
            // Fail closed: tables this agent does not know could be misread, or damaged by its writes.
            throw new InvalidOperationException(
                $"{FileName} was written by a newer agent (schema version {version}; this one knows up to {SchemaVersion})");
        }
        for (var step = version; step < SchemaVersion; step++)
        {
            Execute(Migrations[step], tx);
        }
        Execute($"PRAGMA user_version = {SchemaVersion}", tx);
        tx.Commit();
        return version;
    }

    private string Now() => _time.GetUtcNow().ToString("O", CultureInfo.InvariantCulture);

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

    /// <summary>
    /// Inserts events within one transaction, one prepared statement for all of them. Only a repeated
    /// key is skipped: INSERT OR IGNORE would also skip a row that broke any other rule of the table,
    /// and that row would vanish without a trace. Each event keeps the span current when it is saved:
    /// the read of its file or page (ADR 020).
    /// </summary>
    private sealed class EventInsert : IDisposable
    {
        private readonly SqliteCommand _command;
        private readonly SqliteParameter _key, _connector, _type, _source, _payload;

        public EventInsert(SqliteConnection connection, SqliteTransaction tx, string storedAt)
        {
            _command = connection.CreateCommand();
            _command.Transaction = tx;
            _command.CommandText = """
                INSERT INTO events (key, connector, type, source, payload, stored_at, trace)
                VALUES ($key, $connector, $type, $source, $payload, $stored_at, $trace)
                ON CONFLICT (key) DO NOTHING
                """;
            (_key, _connector, _type, _source, _payload) = (Text("$key"), Text("$connector"), Text("$type"), Text("$source"), Text("$payload"));
            _command.Parameters.AddWithValue("$stored_at", storedAt);
            _command.Parameters.AddWithValue("$trace", (object?)Tracing.CurrentTraceParent ?? DBNull.Value);
        }

        public void Add(string key, string connector, string type, string source, string payload)
        {
            (_key.Value, _connector.Value, _type.Value, _source.Value, _payload.Value) = (key, connector, type, source, payload);
            _command.ExecuteNonQuery();
        }

        public void Dispose() => _command.Dispose();

        private SqliteParameter Text(string name) => _command.Parameters.Add(name, SqliteType.Text);
    }

    /// <summary>
    /// A row that could not be trusted, as stored and sent: what the source wrote, and why. Content
    /// over <see cref="MaxPartChars"/> arrives as parts 1…<paramref name="Parts"/> sharing
    /// <paramref name="QuarantineKey"/>; joined, their content hashes to <paramref name="ContentSha256"/>.
    /// </summary>
    private sealed record QuarantinedEvent(
        string StoreId, string Source, int Row, string Reason, string Content,
        int Part, int Parts, string QuarantineKey, string ContentSha256);

    /// <summary>A row quarantined as cut off that a later read of the same file found complete.</summary>
    private sealed record ResolvedEvent(string StoreId, string Source, int Row, string Reason);

    /// <summary>The notice for a dead letter: which event, how big, and why. Never its content.</summary>
    private sealed record DeadLetteredEvent(string StoreId, string Key, string Type, int Bytes, string Reason);

    /// <summary>
    /// A file the agent recorded: its outcome, and how many lines and quarantined rows this read
    /// stored (0 and 0 for a header-only export). Never its content.
    /// </summary>
    /// <param name="Detail">For a file not read, why, as the agent logged it (a missing column, the size limit), so the
    /// alert can say: at most <see cref="DetailLimit"/> characters. Null for a file read.</param>
    private sealed record FileReceivedEvent(
        string StoreId, string Source, string Outcome, int Lines, int Quarantined, long SizeBytes, DateTime LastWriteUtc, string? Detail);

    /// <summary>The most characters of a reason a file was not read that go to the cloud.</summary>
    public const int DetailLimit = 300;

    private static string? Shorten(string? detail) => detail is { Length: > DetailLimit } ? detail[..DetailLimit] : detail;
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
