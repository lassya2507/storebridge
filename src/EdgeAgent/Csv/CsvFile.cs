using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Microsoft.VisualBasic.FileIO;

namespace EdgeAgent.Csv;

/// <summary>A row we could not trust, kept with the reason instead of being dropped.</summary>
/// <param name="Content">The row as read, so store IT can see exactly what the source wrote.</param>
/// <param name="Key">
/// Same problem, same key: re-reading a grown file reports its bad rows again, and the store keeps
/// one copy per key. Unlike a record's key it includes the file name and row, because a quarantine
/// entry is a problem found at one place in one file. Built by <see cref="CsvFile.Quarantine"/>.
/// </param>
public sealed record QuarantinedRow(int Row, string Content, string Reason, string Key);

/// <summary>
/// A record read from one row of a file. Python equivalent: a <c>typing.Protocol</c> with a
/// <c>source_row</c> attribute.
/// </summary>
public interface IFileRecord : IRecord
{
    /// <summary>Data row in the source file (1 = first row after the header).</summary>
    int SourceRow { get; }
}

/// <summary>
/// The outcome of reading one file. Every data row ends up in exactly one of
/// <see cref="Records"/> or <see cref="Quarantined"/>, unless the whole file is rejected.
/// </summary>
public sealed record CsvParseResult<T>(
    IReadOnlyList<T> Records,
    IReadOnlyList<QuarantinedRow> Quarantined,
    string? RejectedReason)
{
    public bool FileRejected => RejectedReason is not null;
}

/// <summary>
/// Turns one row's fields into a record, or returns why the row cannot be trusted.
/// A delegate is a named function type. Python equivalent: <c>Callable[[list[str], int], ...]</c>.
/// </summary>
public delegate string? RowMapper<T>(string[] fields, int row, out T? record);

/// <summary>
/// The CSV handling every file-drop parser shares: strict UTF-8, one header row, rows of the right
/// width, and bad rows quarantined with a reason. Each parser supplies only the part that knows its
/// columns.
/// </summary>
public static class CsvFile
{
    // Throws on an invalid byte instead of silently turning it into a replacement character.
    private static readonly UTF8Encoding StrictUtf8 = new(false, throwOnInvalidBytes: true);

    /// <param name="bindHeader">
    /// Given the header, returns the row mapper, or a reason to reject the whole file (for example a
    /// mapped column that is missing). Called once per file, so the mapper can keep per-file state.
    /// </param>
    public static CsvParseResult<T> Read<T>(
        Stream csv, string storeId, string sourceFile,
        Func<IReadOnlyDictionary<string, int>, string[], (RowMapper<T>? Mapper, string? Problem)> bindHeader)
    {
        ArgumentNullException.ThrowIfNull(csv);
        ArgumentNullException.ThrowIfNull(bindHeader);

        try
        {
            // Python equivalent: csv.reader. `using` closes it at the end of the block, like `with`.
            using var parser = new TextFieldParser(csv, StrictUtf8, detectEncoding: false, leaveOpen: true)
            {
                TextFieldType = FieldType.Delimited,
                Delimiters = [","],
                HasFieldsEnclosedInQuotes = true,
                TrimWhiteSpace = false,
            };
            return ReadAll(parser, storeId, sourceFile, bindHeader);
        }
        catch (DecoderFallbackException)
        {
            return Rejected<T>("the file is not valid UTF-8; check the exporting system's encoding setting");
        }
    }

    private static CsvParseResult<T> ReadAll<T>(
        TextFieldParser parser, string storeId, string sourceFile,
        Func<IReadOnlyDictionary<string, int>, string[], (RowMapper<T>? Mapper, string? Problem)> bindHeader)
    {
        string[]? header;
        try
        {
            header = parser.ReadFields();
        }
        catch (MalformedLineException)
        {
            return Rejected<T>("the header row is malformed");
        }
        if (header is null)
        {
            return Rejected<T>("the file is empty");
        }

        // A file saved by Excel starts with a byte-order mark; it is not part of the column name.
        header[0] = header[0].TrimStart('\uFEFF');

        var position = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < header.Length; i++)
        {
            if (!position.TryAdd(header[i], i))
            {
                return Rejected<T>($"column '{header[i]}' appears twice in the header");
            }
        }

        var (mapper, problem) = bindHeader(position, header);
        if (mapper is null)
        {
            return Rejected<T>(problem ?? "the header could not be mapped");
        }

        var records = new List<T>();
        var quarantined = new List<QuarantinedRow>();
        var row = 0;

        while (!parser.EndOfData)
        {
            row++;
            string[]? fields;
            try
            {
                fields = parser.ReadFields();
            }
            catch (MalformedLineException)
            {
                // Typically a quote that never closes: a file cut off mid-field.
                quarantined.Add(Quarantine(storeId, sourceFile, row, parser.ErrorLine, "malformed quoting"));
                continue;
            }
            if (fields is null)
            {
                break;
            }

            if (fields.Length != header.Length)
            {
                quarantined.Add(Quarantine(storeId, sourceFile, row, ToCsv(fields),
                    $"row has {fields.Length} fields; the header has {header.Length}"));
                continue;
            }

            var reason = mapper(fields, row, out var record);
            if (record is null)
            {
                quarantined.Add(Quarantine(storeId, sourceFile, row, ToCsv(fields), reason ?? "row rejected"));
            }
            else
            {
                records.Add(record);
            }
        }

        return new CsvParseResult<T>(records, quarantined, RejectedReason: null);
    }

    /// <summary>A quarantined row with its key. Public so the connector keys its own entries the same way.</summary>
    public static QuarantinedRow Quarantine(string storeId, string sourceFile, int row, string content, string reason) =>
        new(row, content, reason, Sha256Hex(LengthPrefixed(
            storeId, sourceFile, row.ToString(CultureInfo.InvariantCulture), content, reason)));

    /// <summary>
    /// Joins values so that no two different lists give the same text: each is prefixed with its
    /// length, so ("A1", "23") and ("A12", "3") cannot collide. `params` lets callers pass any
    /// number of strings. Python equivalent: <c>def f(*parts)</c>.
    /// </summary>
    public static string LengthPrefixed(params string[] parts)
    {
        var sb = new StringBuilder();
        foreach (var part in parts)
        {
            sb.Append(part.Length).Append(':').Append(part).Append('|');
        }
        return sb.ToString();
    }

    public static string Sha256Hex(string text) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    /// <summary>A number written without trailing zeros, so 3.27 and 3.270 key the same.</summary>
    public static string Canonical(decimal value) =>
        value.ToString("0.############################", CultureInfo.InvariantCulture);

    /// <summary>Re-encodes parsed fields as one CSV row, quoting where needed.</summary>
    private static string ToCsv(string[] fields) =>
        string.Join(',', fields.Select(v =>
            v.IndexOfAny([',', '"', '\r', '\n']) >= 0 ? $"\"{v.Replace("\"", "\"\"", StringComparison.Ordinal)}\"" : v));

    private static CsvParseResult<T> Rejected<T>(string reason) => new([], [], reason);
}
