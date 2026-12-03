using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using EdgeAgent.Csv;

namespace EdgeAgent.FileDrop;

/// <summary>Reads one file's bytes into records. The connector passes the file name for keys and logs.</summary>
public delegate CsvParseResult<T> FileParser<T>(Stream csv, string sourceFile);

/// <summary>
/// Connects one export folder to the agent: finds finished files, skips ones already dealt with,
/// reads each new one, and saves its records and quarantined rows together with the ledger entry
/// that marks it done. The same class serves every CSV feed; only the parser and the record type
/// differ.
/// </summary>
/// <remarks>
/// The events and the ledger entry are one transaction, so a crash leaves both or neither: a file
/// is never marked done without its events, and a restart never stores a file's events twice.
/// `T` is a type parameter: Python's <c>Generic[T]</c>, checked by the compiler; `where` says it
/// must be a record with a row number.
/// </remarks>
public sealed class FileDropConnector<T> : IConnector
    where T : IFileRecord
{
    public const string UnterminatedReason = FileDropConnector.UnterminatedReason;

    private readonly DropFolderScanner _scanner;
    private readonly IFileStore<T> _store;
    private readonly FileLedger _ledger;
    private readonly FileParser<T> _parse;
    private readonly string _storeId;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;

    /// <param name="name">Shown in logs, e.g. "POS" or "Cooler".</param>
    /// <param name="store">Where the files' events and ledger entries are saved; the ledger is rebuilt from it.</param>
    public FileDropConnector(
        string name, DropFolderScanner scanner, IFileStore<T> store, FileParser<T> parse,
        string storeId, TimeProvider time, ILogger logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        Name = name;
        _scanner = scanner ?? throw new ArgumentNullException(nameof(scanner));
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _ledger = new FileLedger(store.LedgerEntries());
        _parse = parse ?? throw new ArgumentNullException(nameof(parse));
        _storeId = storeId;
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public string Name { get; }

    /// <summary>
    /// File reads are local and short, so a pass runs to the end once started: a file is never
    /// left half stored because the agent was asked to stop.
    /// </summary>
    public Task PollAsync(CancellationToken cancellationToken)
    {
        Poll();
        return Task.CompletedTask;
    }

    /// <summary>One pass over the drop folder. Returns what was recorded in the ledger this pass.</summary>
    /// <exception cref="Exception">Whatever the store throws; the file is not marked done.</exception>
    public IReadOnlyList<LedgerEntry> Poll()
    {
        var recorded = new List<LedgerEntry>();

        foreach (var file in _scanner.Scan())
        {
            if (file.Readiness == Readiness.NotReady || _ledger.IsKnown(file))
            {
                continue;
            }

            // A trace starts here, one per file read (ADR 020): its events are saved inside this span,
            // so each keeps the span's context and the cloud's spans join the file's trace.
            using var span = Tracing.Source.StartActivity("read file");
            span?.SetTag("storebridge.connector", Name).SetTag("storebridge.file", Path.GetFileName(file.Path));

            // A switch expression: Python's `match file.readiness:` returning a value. Each arm gives
            // the ledger entry, and the read when the file was read; null when it could not be read.
            (LedgerEntry Entry, SourceRead<T>? Read)? done = file.Readiness switch
            {
                Readiness.Ready => Process(file, unterminated: false),
                Readiness.Unterminated => Process(file, unterminated: true),
                Readiness.TooLarge => (Entry(file, null, FileOutcome.TooLarge, "over the size limit; not opened"), null),
                Readiness.Refused => (Entry(file, null, FileOutcome.Refused, "a link, or a file the agent may not open; not opened"), null),
                Readiness.Empty => (Entry(file, null, FileOutcome.Empty, "zero bytes; not opened"), null),
                _ => throw new InvalidOperationException($"unexpected readiness {file.Readiness}"),
            };
            if (done is null)
            {
                span?.SetTag("storebridge.outcome", "not read yet");
                continue; // could not read it this pass; the next pass tries again
            }

            // One transaction; the file counts as done only once it has committed.
            var (entry, read) = done.Value;
            try
            {
                _store.Save(entry, read);
            }
            catch (Exception e)
            {
                span?.SetStatus(ActivityStatusCode.Error, $"not saved ({e.GetType().Name})");
                throw;
            }
            _ledger.Add(entry);
            recorded.Add(entry);
            Log(entry, read);
            Describe(span, entry, read);
        }

        return recorded;
    }

    /// <summary>What the read span says: the outcome and counts, as the log does; a file not read is an error.</summary>
    private static void Describe(Activity? span, LedgerEntry entry, SourceRead<T>? read)
    {
        span?.SetTag("storebridge.outcome", entry.Outcome.ToString())
            .SetTag("storebridge.records", read?.Records.Count ?? 0)
            .SetTag("storebridge.quarantined", read?.Quarantined.Count ?? 0);
        if (entry.Outcome is not (FileOutcome.Processed or FileOutcome.Duplicate))
        {
            span?.SetStatus(ActivityStatusCode.Error, entry.Detail);
        }
    }

    /// <summary>Counts only: row contents stay out of the logs; they are in the outbox's quarantine events.</summary>
    private void Log(LedgerEntry entry, SourceRead<T>? read)
    {
        var file = Path.GetFileName(entry.Path);
        switch (entry.Outcome)
        {
            case FileOutcome.Processed:
                _logger.Log(read is { Quarantined.Count: > 0 } ? LogLevel.Warning : LogLevel.Information,
                    "{Name} file {File}: {Detail}", Name, file, entry.Detail);
                break;
            case FileOutcome.Duplicate:
                _logger.LogInformation("{Name} file {File}: {Detail}", Name, file, entry.Detail);
                break;
            default:
                _logger.LogWarning("{Name} file {File}: {Outcome}, {Detail}", Name, file, entry.Outcome, entry.Detail);
                break;
        }
    }

    private (LedgerEntry Entry, SourceRead<T>? Read)? Process(ScannedFile file, bool unterminated)
    {
        byte[] bytes;
        try
        {
            bytes = ReadScannedBytes(file);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning("{Name} file {File}: could not read it ({Error}); will try again", Name, Path.GetFileName(file.Path), e.GetType().Name);
            return null;
        }

        var sha = Sha256Hex(bytes);
        if (_ledger.FindProcessed(sha) is { } original)
        {
            return (Entry(file, sha, FileOutcome.Duplicate, $"same bytes as {Path.GetFileName(original.Path)}; not read again"), null);
        }

        // An unterminated file is parsed only up to its last newline; what follows is set aside.
        var parseLength = unterminated ? Array.LastIndexOf(bytes, (byte)'\n') + 1 : bytes.Length;
        if (parseLength == 0)
        {
            return (Entry(file, sha, FileOutcome.Rejected, "no complete line: not even the header ends with a newline"), null);
        }

        CsvParseResult<T> result;
        using (var stream = new MemoryStream(bytes, 0, parseLength, writable: false))
        {
            result = _parse(stream, Path.GetFileName(file.Path));
        }

        if (result.FileRejected)
        {
            return (Entry(file, sha, FileOutcome.Rejected, result.RejectedReason), null);
        }

        var completeRows = result.Records.Count + result.Quarantined.Count;
        var earlier = EarlierReadOfThisFile(file, bytes);

        // A file that grew since an earlier pass (a sensor log gains a row a minute) has its old
        // rows stored already, so they are skipped. A row is one line, so appending can only add
        // rows, never change one (ADR 012). Python equivalent: a list comprehension with an `if`.
        var from = earlier?.Stored?.Rows ?? 0;
        IReadOnlyList<T> records = [.. result.Records.Where(r => r.SourceRow > from)];
        IReadOnlyList<QuarantinedRow> quarantined = [.. result.Quarantined.Where(q => q.Row > from)];
        var storedEarlier = completeRows - records.Count - quarantined.Count;

        if (unterminated)
        {
            // Lenient decoding on purpose: the cut can fall inside a multi-byte character, and this
            // text is only for people to read.
            var tail = Encoding.UTF8.GetString(bytes, parseLength, bytes.Length - parseLength);
            quarantined = [.. quarantined,
                CsvFile.Quarantine(_storeId, Path.GetFileName(file.Path), completeRows + 1, tail, UnterminatedReason)];
        }

        int? resolved = earlier?.CutOffRow is { } cut && completeRows >= cut ? cut : null;

        var stored = new StoredPrefix(parseLength, completeRows,
            parseLength == bytes.Length ? sha : Sha256Hex(bytes.AsSpan(0, parseLength)));
        // `with` copies the record changing one field. Python equivalent: dataclasses.replace.
        var processed = Entry(file, sha, FileOutcome.Processed,
            $"{records.Count} lines, {quarantined.Count} quarantined"
            + (storedEarlier == 0 ? "" : $", {storedEarlier} stored earlier")
            + (resolved is null ? "" : $", row {resolved} no longer cut off")) with { Stored = stored };
        return (processed, new SourceRead<T>(file.Path, records, quarantined, resolved));
    }

    /// <summary>
    /// Reads exactly the size the scanner saw. Memory stays within the size limit even if the file
    /// has grown since, and the bytes fingerprinted are the bytes parsed. Throws an IOException if
    /// the file shrank or vanished, so the next pass looks again.
    /// </summary>
    private static byte[] ReadScannedBytes(ScannedFile file)
    {
        using var stream = new FileStream(file.Path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var bytes = new byte[file.SizeBytes];
        stream.ReadExactly(bytes);
        return bytes;
    }

    /// <summary>
    /// The ledger entry of an earlier pass that processed this same file, if the file still starts
    /// with exactly the bytes that pass stored: the same file, grown. A different export reusing
    /// the name gets null, so it is read in full and never resolves the old file's cut row.
    /// </summary>
    private LedgerEntry? EarlierReadOfThisFile(ScannedFile file, byte[] bytes) =>
        _ledger.LastFor(file.Path) is { Outcome: FileOutcome.Processed, Stored: { } stored } earlier
        && bytes.Length >= stored.Length
        && Sha256Hex(bytes.AsSpan(0, (int)stored.Length)) == stored.Sha256
            ? earlier
            : null;

    private static string Sha256Hex(ReadOnlySpan<byte> bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    private LedgerEntry Entry(ScannedFile file, string? sha256, FileOutcome outcome, string? detail) =>
        new(file.Path, file.SizeBytes, file.LastWriteUtc, sha256, outcome, detail, _time.GetUtcNow());
}

/// <summary>What all file-drop connectors share, whatever their record type.</summary>
public static class FileDropConnector
{
    public const string UnterminatedReason = "no newline at the end of the file: the last row may be cut off";
}
