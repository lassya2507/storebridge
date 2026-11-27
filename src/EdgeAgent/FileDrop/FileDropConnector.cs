using System.Security.Cryptography;
using System.Text;
using EdgeAgent.Csv;

namespace EdgeAgent.FileDrop;

/// <summary>Reads one file's bytes into records. The connector passes the file name for keys and logs.</summary>
public delegate CsvParseResult<T> FileParser<T>(Stream csv, string sourceFile);

/// <summary>
/// Connects one export folder to the agent: finds finished files, skips ones already dealt with,
/// reads each new one, stores its records and quarantined rows, and only then marks it done. The
/// same class serves every CSV feed; only the parser and the record type differ.
/// </summary>
/// <remarks>
/// Order matters. If the agent dies after storing but before the ledger entry, the file is read
/// again on restart and the idempotency keys make the repeat harmless. The reverse order would
/// mark a file done whose records were never stored. `T` is a type parameter: Python's
/// <c>Generic[T]</c>, checked by the compiler; `where` says it must be a record with a row number.
/// </remarks>
public sealed class FileDropConnector<T> : IConnector
    where T : IFileRecord
{
    public const string UnterminatedReason = FileDropConnector.UnterminatedReason;

    private readonly DropFolderScanner _scanner;
    private readonly FileLedger _ledger;
    private readonly IRecordSink<T> _sink;
    private readonly FileParser<T> _parse;
    private readonly string _storeId;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;

    /// <param name="name">Shown in logs, e.g. "POS" or "Cooler".</param>
    public FileDropConnector(
        string name, DropFolderScanner scanner, FileLedger ledger, IRecordSink<T> sink, FileParser<T> parse,
        string storeId, TimeProvider time, ILogger logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        Name = name;
        _scanner = scanner ?? throw new ArgumentNullException(nameof(scanner));
        _ledger = ledger ?? throw new ArgumentNullException(nameof(ledger));
        _sink = sink ?? throw new ArgumentNullException(nameof(sink));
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
    /// <exception cref="Exception">Whatever the sink throws; the file is not marked done.</exception>
    public IReadOnlyList<LedgerEntry> Poll()
    {
        var recorded = new List<LedgerEntry>();

        foreach (var file in _scanner.Scan())
        {
            if (file.Readiness == Readiness.NotReady || _ledger.IsKnown(file))
            {
                continue;
            }

            // A switch expression: Python's `match file.readiness:` returning a value.
            var entry = file.Readiness switch
            {
                Readiness.Ready => Process(file, unterminated: false),
                Readiness.Unterminated => Process(file, unterminated: true),
                Readiness.TooLarge => Entry(file, null, FileOutcome.TooLarge, "over the size limit; not opened"),
                Readiness.Refused => Entry(file, null, FileOutcome.Refused, "a link, or a file the agent may not open; not opened"),
                Readiness.Empty => Entry(file, null, FileOutcome.Empty, "zero bytes; not opened"),
                _ => throw new InvalidOperationException($"unexpected readiness {file.Readiness}"),
            };
            if (entry is null)
            {
                continue; // could not read it this pass; the next pass tries again
            }

            _ledger.Record(entry);
            recorded.Add(entry);
            if (entry.Outcome is not (FileOutcome.Processed or FileOutcome.Duplicate))
            {
                _logger.LogWarning("{Name} file {File}: {Outcome}, {Detail}", Name, Path.GetFileName(entry.Path), entry.Outcome, entry.Detail);
            }
        }

        return recorded;
    }

    private LedgerEntry? Process(ScannedFile file, bool unterminated)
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
            var duplicate = Entry(file, sha, FileOutcome.Duplicate, $"same bytes as {Path.GetFileName(original.Path)}; not read again");
            _logger.LogInformation("{Name} file {File}: {Detail}", Name, Path.GetFileName(file.Path), duplicate.Detail);
            return duplicate;
        }

        // An unterminated file is parsed only up to its last newline; what follows is set aside.
        var parseLength = unterminated ? Array.LastIndexOf(bytes, (byte)'\n') + 1 : bytes.Length;
        if (parseLength == 0)
        {
            return Entry(file, sha, FileOutcome.Rejected, "no complete line: not even the header ends with a newline");
        }

        CsvParseResult<T> result;
        using (var stream = new MemoryStream(bytes, 0, parseLength, writable: false))
        {
            result = _parse(stream, Path.GetFileName(file.Path));
        }

        if (result.FileRejected)
        {
            return Entry(file, sha, FileOutcome.Rejected, result.RejectedReason);
        }

        var completeRows = result.Records.Count + result.Quarantined.Count;
        var earlier = EarlierReadOfThisFile(file, bytes);

        // A file that grew since an earlier pass (a sensor log gains a row a minute) has its old
        // rows stored already. They are skipped, except the last one: bytes appended after it can
        // still change it, for example a quoted field that had not closed yet. Its key makes
        // storing it twice harmless. Python equivalent: a list comprehension with an `if`.
        var from = earlier?.Stored?.Rows ?? 0;
        IReadOnlyList<T> records = [.. result.Records.Where(r => r.SourceRow >= from)];
        IReadOnlyList<QuarantinedRow> quarantined = [.. result.Quarantined.Where(q => q.Row >= from)];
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
        _sink.Store(new SourceRead<T>(file.Path, records, quarantined, resolved));

        var stored = new StoredPrefix(parseLength, completeRows,
            parseLength == bytes.Length ? sha : Sha256Hex(bytes.AsSpan(0, parseLength)));
        // `with` copies the record changing one field. Python equivalent: dataclasses.replace.
        var processed = Entry(file, sha, FileOutcome.Processed,
            $"{records.Count} lines, {quarantined.Count} quarantined"
            + (storedEarlier == 0 ? "" : $", {storedEarlier} stored earlier")
            + (resolved is null ? "" : $", row {resolved} no longer cut off")) with { Stored = stored };
        // Row contents stay out of the logs; they are in the quarantine store.
        _logger.Log(quarantined.Count == 0 ? LogLevel.Information : LogLevel.Warning,
            "{Name} file {File}: {Detail}", Name, Path.GetFileName(file.Path), processed.Detail);
        return processed;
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
