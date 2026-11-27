using System.Security.Cryptography;
using System.Text;
using EdgeAgent.Csv;

namespace EdgeAgent.FileDrop;

/// <summary>Everything one pass read from one file.</summary>
/// <param name="ResolvedCutOffRow">
/// A row that an earlier read of this same file quarantined as cut off, and that this read found
/// complete. The store marks that quarantine entry resolved. Null when there is none.
/// </param>
public sealed record FileRead<T>(
    string SourcePath,
    IReadOnlyList<T> Records,
    IReadOnlyList<QuarantinedRow> Quarantined,
    int? ResolvedCutOffRow);

/// <summary>
/// Where a connector puts what it read. Item 4's SQLite outbox will implement this.
/// Python equivalent: a <c>typing.Protocol</c> with one method.
/// </summary>
public interface IRecordSink<T>
{
    /// <summary>
    /// Stores one read. Must be durable when it returns, because the file is marked done in the
    /// ledger straight afterwards. Throws if it cannot store.
    /// </summary>
    void Store(FileRead<T> read);
}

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
/// <c>Generic[T]</c>, checked by the compiler.
/// </remarks>
public sealed class FileDropConnector<T> : IConnector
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

        var quarantined = result.Quarantined;
        var completeRows = result.Records.Count + result.Quarantined.Count;
        CutOffRow? cutOff = null;
        if (unterminated)
        {
            var row = completeRows + 1;
            // Lenient decoding on purpose: the cut can fall inside a multi-byte character, and this
            // text is only for people to read.
            var tail = Encoding.UTF8.GetString(bytes, parseLength, bytes.Length - parseLength);
            quarantined = [.. result.Quarantined,
                CsvFile.Quarantine(_storeId, Path.GetFileName(file.Path), row, tail, UnterminatedReason)];
            cutOff = new CutOffRow(row, parseLength, Sha256Hex(bytes.AsSpan(0, parseLength)));
        }

        var resolved = ResolvedCutOff(file, bytes, completeRows);
        _sink.Store(new FileRead<T>(file.Path, result.Records, quarantined, resolved));

        // `with` copies the record changing one field. Python equivalent: dataclasses.replace.
        var processed = Entry(file, sha, FileOutcome.Processed,
            $"{result.Records.Count} lines, {quarantined.Count} quarantined"
            + (resolved is null ? "" : $", row {resolved} no longer cut off")) with { CutOff = cutOff };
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
    /// The row an earlier read of this file set aside as cut off, if this read has it complete.
    /// Only when this file starts with exactly the bytes that came before the cut: a different
    /// export reusing the same name must never resolve the old row.
    /// </summary>
    private int? ResolvedCutOff(ScannedFile file, byte[] bytes, int completeRows)
    {
        if (_ledger.LastFor(file.Path)?.CutOff is not { } earlier)
        {
            return null;
        }

        var grown = bytes.Length >= earlier.PrefixLength
            && Sha256Hex(bytes.AsSpan(0, (int)earlier.PrefixLength)) == earlier.PrefixSha256;
        return grown && completeRows >= earlier.Row ? earlier.Row : null;
    }

    private static string Sha256Hex(ReadOnlySpan<byte> bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    private LedgerEntry Entry(ScannedFile file, string? sha256, FileOutcome outcome, string? detail) =>
        new(file.Path, file.SizeBytes, file.LastWriteUtc, sha256, outcome, detail, _time.GetUtcNow());
}

/// <summary>What all file-drop connectors share, whatever their record type.</summary>
public static class FileDropConnector
{
    public const string UnterminatedReason = "no newline at the end of the file: the last row may be cut off";
}
