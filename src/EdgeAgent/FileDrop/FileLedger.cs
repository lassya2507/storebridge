using System.Text.Json.Serialization;

namespace EdgeAgent.FileDrop;

/// <summary>What the agent did with one file.</summary>
public enum FileOutcome
{
    /// <summary>Read; its lines and quarantined rows were saved with this entry, in one transaction.</summary>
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

/// <summary>One entry of the ledger, saved in the outbox as JSON. Python equivalent: a frozen dataclass.</summary>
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
/// What the agent remembers about the drop files it has dealt with: rebuilt at startup from the
/// entries saved in the outbox, and kept up to date as the connector saves new ones. Python
/// equivalent: a class around two dicts.
/// </summary>
/// <remarks>
/// The ledger saves work; it is not what prevents double counting. The idempotency keys on each
/// event do that. Entries are saved in the same transaction as the file's events
/// (<see cref="IFileStore{T}"/>), so a file is never marked done without them.
/// </remarks>
public sealed class FileLedger
{
    private readonly Dictionary<string, LedgerEntry> _byPath = new(StringComparer.Ordinal);
    private readonly Dictionary<string, LedgerEntry> _processedByFingerprint = new(StringComparer.Ordinal);

    /// <param name="saved">The entries saved before this start, oldest first.</param>
    public FileLedger(IEnumerable<LedgerEntry> saved)
    {
        ArgumentNullException.ThrowIfNull(saved);
        foreach (var entry in saved)
        {
            // Later entries override earlier ones for the same path. Non-final outcomes stay in the
            // outbox for the record but are not loaded, so those files are retried after a restart.
            if (entry.IsFinal)
            {
                Add(entry);
            }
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

    /// <summary>Remembers an entry the connector has just saved.</summary>
    public void Add(LedgerEntry entry)
    {
        ArgumentNullException.ThrowIfNull(entry);
        _byPath[entry.Path] = entry;
        if (entry.Outcome == FileOutcome.Processed && entry.Sha256 is not null)
        {
            _processedByFingerprint.TryAdd(entry.Sha256, entry);
        }
    }
}
