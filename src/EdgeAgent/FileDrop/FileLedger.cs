using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace EdgeAgent.FileDrop;

/// <summary>What the agent did with one file.</summary>
public enum FileOutcome
{
    /// <summary>Read; its lines and quarantined rows were stored before this was recorded.</summary>
    Processed,

    /// <summary>Same bytes as a file already processed under another name; not read again.</summary>
    Duplicate,

    /// <summary>The parser rejected the whole file, for example a mapped column was missing.</summary>
    Rejected,

    TooLarge,
    Refused,
    Empty,
}

/// <summary>How far one read of a file got. Everything in that part was stored.</summary>
/// <param name="Length">
/// Bytes parsed: the whole file, or up to its last newline when the last row was cut off.
/// </param>
/// <param name="Rows">Complete rows in those bytes, stored or quarantined.</param>
/// <param name="Sha256">
/// Fingerprint of those bytes. A later read that starts with the same bytes is the same file,
/// grown, not a new export reusing the name.
/// </param>
public sealed record StoredPrefix(long Length, int Rows, string Sha256);

/// <summary>One line of the ledger. Python equivalent: a frozen dataclass written with json.dumps.</summary>
/// <param name="Sha256">The file's fingerprint; null when it was never opened (too large, refused, empty).</param>
/// <param name="Stored">How much of a processed file was read and stored; null for other outcomes.</param>
public sealed record LedgerEntry(
    string Path,
    long SizeBytes,
    DateTime LastWriteUtc,
    string? Sha256,
    FileOutcome Outcome,
    string? Detail,
    DateTimeOffset RecordedAtUtc,
    StoredPrefix? Stored = null)
{
    /// <summary>
    /// Processed and Duplicate are final. Every other outcome depends on configuration or
    /// permissions, which only change across a restart, so those files are tried again then.
    /// </summary>
    [JsonIgnore]
    public bool IsFinal => Outcome is FileOutcome.Processed or FileOutcome.Duplicate;

    /// <summary>
    /// The row quarantined as cut off when the file was read without a final newline: the one
    /// after the stored part. Null when nothing was cut off.
    /// </summary>
    [JsonIgnore]
    public int? CutOffRow => Stored is { } s && s.Length < SizeBytes ? s.Rows + 1 : null;
}

/// <summary>
/// The agent's record of which drop files it has dealt with, kept in its own state folder because
/// the drop folder is read-only. One JSON object per line, appended and flushed to disk.
/// </summary>
/// <remarks>
/// The ledger saves work; it is not what prevents double counting. The idempotency keys on each
/// line do that. So when the ledger is unsure (a torn last write, an unreadable line) it forgets,
/// and the file is simply read again. One agent per ledger: the file is locked while open.
/// Item 4 moves this into the SQLite outbox so "file done" and "its events queued" commit together.
/// </remarks>
public sealed class FileLedger : IDisposable
{
    private static readonly JsonSerializerOptions Json = new() { Converters = { new JsonStringEnumConverter() } };

    private readonly FileStream _stream;
    private readonly Dictionary<string, LedgerEntry> _byPath = new(StringComparer.Ordinal);
    private readonly Dictionary<string, LedgerEntry> _processedByFingerprint = new(StringComparer.Ordinal);

    /// <summary>Lines dropped when the ledger was loaded; their files will be read again.</summary>
    public int UnreadableLines { get; }

    public FileLedger(string ledgerPath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ledgerPath);

        // FileShare.None locks the file: a second agent pointed at the same ledger fails at
        // startup, instead of two agents both processing every file.
        _stream = new FileStream(ledgerPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        try
        {
            UnreadableLines = Load();
        }
        catch
        {
            _stream.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The cheap check, which reads no file: same path, size and modified time as a file already
    /// dealt with. A file that has grown or been rewritten is not known, so it is read again.
    /// </summary>
    public bool IsKnown(ScannedFile file) =>
        _byPath.TryGetValue(file.Path, out var entry)
        && entry.SizeBytes == file.SizeBytes
        && entry.LastWriteUtc == file.LastWriteUtc;

    /// <summary>A processed file with these exact bytes, under any name; null if none.</summary>
    /// <remarks>
    /// Only processed files count. A rejected file resent after the column map was fixed must be
    /// read, not dismissed as a duplicate of the rejected copy.
    /// </remarks>
    public LedgerEntry? FindProcessed(string sha256) => _processedByFingerprint.GetValueOrDefault(sha256);

    /// <summary>The latest entry for this path, even if the file has changed since; null if none.</summary>
    public LedgerEntry? LastFor(string path) => _byPath.GetValueOrDefault(path);

    /// <summary>Appends one entry and forces it to disk before returning.</summary>
    public void Record(LedgerEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);

        // One write per entry, newline included, so a crash can tear at most the last line.
        byte[] line = [.. JsonSerializer.SerializeToUtf8Bytes(entry, Json), (byte)'\n'];
        _stream.Write(line);
        _stream.Flush(flushToDisk: true); // Python equivalent: f.flush(); os.fsync(f.fileno())
        Index(entry);
    }

    public void Dispose() => _stream.Dispose();

    private int Load()
    {
        var bytes = new byte[_stream.Length];
        _stream.ReadExactly(bytes);

        // Anything after the last newline is a write torn by a crash. Cut it off, so the next
        // entry starts on a clean line instead of being glued to the fragment.
        var end = Array.LastIndexOf(bytes, (byte)'\n') + 1;
        var unreadable = end < bytes.Length ? 1 : 0;
        _stream.SetLength(end);
        _stream.Seek(0, SeekOrigin.End);

        foreach (var line in Encoding.UTF8.GetString(bytes, 0, end).Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            LedgerEntry? entry;
            try
            {
                entry = JsonSerializer.Deserialize<LedgerEntry>(line, Json);
            }
            catch (JsonException)
            {
                entry = null;
            }

            if (entry is null || string.IsNullOrEmpty(entry.Path))
            {
                unreadable++;
                continue;
            }

            // Later lines override earlier ones for the same path. Non-final outcomes are kept
            // on disk for the record but not loaded, so those files are retried after a restart.
            if (entry.IsFinal)
            {
                Index(entry);
            }
        }

        return unreadable;
    }

    private void Index(LedgerEntry entry)
    {
        _byPath[entry.Path] = entry;
        if (entry.Outcome == FileOutcome.Processed && entry.Sha256 is not null)
        {
            _processedByFingerprint.TryAdd(entry.Sha256, entry);
        }
    }
}
