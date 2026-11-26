using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Microsoft.VisualBasic.FileIO;

namespace EdgeAgent.Pos;

/// <summary>
/// Reads one POS export into canonical <see cref="PosLine"/>s. Rows that cannot be trusted are
/// quarantined with a reason; the rest of the file still goes through.
/// </summary>
/// <remarks>
/// What counts as bad comes from the real UCI export, not from guesses. Negative quantities
/// (returns), C-prefixed invoices (cancellations), blank customer IDs (no loyalty card), blank
/// descriptions, codes such as POST or BANK CHARGES, and zero prices all occur in real sales,
/// so they are accepted. Quarantined: a zero quantity, a negative price, an unreadable number
/// or time, a time the store's clock never showed, and a row with the wrong number of fields.
/// </remarks>
public static class PosCsvParser
{
    private const string TimestampFormat = "yyyy-MM-dd HH:mm:ss";

    // Throws on an invalid byte instead of silently turning it into a replacement character.
    private static readonly UTF8Encoding StrictUtf8 = new(false, throwOnInvalidBytes: true);

    public static PosParseResult Parse(
        Stream csv, PosColumnMap map, string storeId, string sourceFile, TimeZoneInfo storeTimeZone)
    {
        ArgumentNullException.ThrowIfNull(csv);
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(storeTimeZone);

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
            return ReadAll(parser, map, storeId, sourceFile, storeTimeZone);
        }
        catch (DecoderFallbackException)
        {
            return Rejected("the file is not valid UTF-8; check the till's export encoding");
        }
    }

    private static PosParseResult ReadAll(
        TextFieldParser parser, PosColumnMap map, string storeId, string sourceFile, TimeZoneInfo zone)
    {
        string[]? header;
        try
        {
            header = parser.ReadFields();
        }
        catch (MalformedLineException)
        {
            return Rejected("the header row is malformed");
        }
        if (header is null)
        {
            return Rejected("the file is empty");
        }

        // A file saved by Excel starts with a byte-order mark; it is not part of the column name.
        header[0] = header[0].TrimStart('﻿');

        var position = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < header.Length; i++)
        {
            if (!position.TryAdd(header[i], i))
            {
                return Rejected($"column '{header[i]}' appears twice in the header");
            }
        }

        var columns = Columns.Resolve(map, position, header, out var problem);
        if (columns is null)
        {
            return Rejected(problem!);
        }

        var lines = new List<PosLine>();
        var quarantined = new List<QuarantinedRow>();
        var seen = new Dictionary<string, int>(StringComparer.Ordinal);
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

            var reason = TryMap(fields, columns, map, storeId, sourceFile, row, zone, seen, out var line);
            if (line is null)
            {
                quarantined.Add(Quarantine(storeId, sourceFile, row, ToCsv(fields), reason!));
            }
            else
            {
                lines.Add(line);
            }
        }

        return new PosParseResult(lines, quarantined, RejectedReason: null);
    }

    /// <summary>Builds a line, or returns why the row cannot be trusted.</summary>
    private static string? TryMap(
        string[] f, Columns c, PosColumnMap map, string storeId, string sourceFile, int row,
        TimeZoneInfo zone, Dictionary<string, int> seen, out PosLine? line)
    {
        line = null;
        var invoice = f[c.Invoice];
        var sku = f[c.Sku];
        if (string.IsNullOrWhiteSpace(invoice)) return $"'{map.Invoice}' is blank";
        if (string.IsNullOrWhiteSpace(sku)) return $"'{map.Sku}' is blank";

        // TryParse is the C# form of try: int(x) / except ValueError, without the exception.
        if (!int.TryParse(f[c.Quantity], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var quantity))
            return $"'{map.Quantity}' value '{f[c.Quantity]}' is not a whole number";
        if (quantity == 0) return $"'{map.Quantity}' is zero";

        // decimal, not double: money must add up exactly. Python equivalent: decimal.Decimal.
        if (!decimal.TryParse(f[c.UnitPrice], NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint,
                CultureInfo.InvariantCulture, out var price))
            return $"'{map.UnitPrice}' value '{f[c.UnitPrice]}' is not a number";
        if (price < 0) return $"'{map.UnitPrice}' is negative";

        if (!DateTime.TryParseExact(f[c.OccurredAt], TimestampFormat, CultureInfo.InvariantCulture,
                DateTimeStyles.None, out var local))
            return $"'{map.OccurredAt}' value '{f[c.OccurredAt]}' is not in {TimestampFormat} form";
        // The hour skipped when clocks go forward: a time the store's clock never showed.
        if (zone.IsInvalidTime(local)) return $"'{map.OccurredAt}' falls in the daylight-saving gap";
        // The repeated hour when clocks go back is ambiguous; .NET takes standard time.
        var occurredAt = new DateTimeOffset(TimeZoneInfo.ConvertTimeToUtc(local, zone));

        var identity = Identity(storeId, invoice, sku, quantity, price, occurredAt);
        var occurrence = seen[identity] = seen.GetValueOrDefault(identity) + 1;

        line = new PosLine(
            IdempotencyKey: Sha256Hex($"{identity}{occurrence}"),
            StoreId: storeId,
            Invoice: invoice,
            Sku: sku,
            Description: Optional(f, c.Description),
            Quantity: quantity,
            UnitPrice: price,
            OccurredAtUtc: occurredAt,
            CustomerId: Optional(f, c.CustomerId),
            Country: Optional(f, c.Country),
            SourceFile: sourceFile,
            SourceRow: row);
        return null;
    }

    /// <summary>
    /// What makes two lines the same sale. Built from content, never from the file name or row
    /// number, so the same sale read from a resent or overlapping file gets the same key.
    /// </summary>
    /// <remarks>
    /// Each value is length-prefixed, so ("A1", "23") and ("A12", "3") cannot collide. Prices are
    /// written without trailing zeros, so 3.27 and 3.270 are the same price.
    /// </remarks>
    private static string Identity(
        string storeId, string invoice, string sku, int quantity, decimal price, DateTimeOffset at) =>
        LengthPrefixed(
            storeId, invoice, sku,
            quantity.ToString(CultureInfo.InvariantCulture),
            price.ToString("0.############################", CultureInfo.InvariantCulture),
            at.ToString("O", CultureInfo.InvariantCulture));

    /// <summary>A quarantined row with its key. Public so the connector keys its own entries the same way.</summary>
    public static QuarantinedRow Quarantine(string storeId, string sourceFile, int row, string content, string reason) =>
        new(row, content, reason, Sha256Hex(LengthPrefixed(
            storeId, sourceFile, row.ToString(CultureInfo.InvariantCulture), content, reason)));

    // `params` lets callers pass any number of strings. Python equivalent: def f(*parts).
    private static string LengthPrefixed(params string[] parts)
    {
        var sb = new StringBuilder();
        foreach (var part in parts)
        {
            sb.Append(part.Length).Append(':').Append(part).Append('|');
        }
        return sb.ToString();
    }

    private static string Sha256Hex(string text) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    private static string? Optional(string[] fields, int index) =>
        index < 0 || string.IsNullOrWhiteSpace(fields[index]) ? null : fields[index];

    /// <summary>Re-encodes parsed fields as one CSV row, quoting where needed.</summary>
    private static string ToCsv(string[] fields) =>
        string.Join(',', fields.Select(v =>
            v.IndexOfAny([',', '"', '\r', '\n']) >= 0 ? $"\"{v.Replace("\"", "\"\"", StringComparison.Ordinal)}\"" : v));

    private static PosParseResult Rejected(string reason) => new([], [], reason);

    /// <summary>Header positions of the mapped columns; -1 for an optional column not exported.</summary>
    private sealed record Columns(
        int Invoice, int Sku, int Quantity, int OccurredAt, int UnitPrice,
        int Description, int CustomerId, int Country)
    {
        public static Columns? Resolve(
            PosColumnMap map, Dictionary<string, int> position, string[] header, out string? problem)
        {
            problem = null;
            var missing = new List<string>();

            int Required(string field, string column)
            {
                if (string.IsNullOrWhiteSpace(column))
                {
                    missing.Add($"{field} has no column configured");
                    return -1;
                }
                return Find(field, column);
            }

            int OptionalColumn(string field, string column) =>
                string.IsNullOrEmpty(column) ? -1 : Find(field, column);

            int Find(string field, string column)
            {
                if (position.TryGetValue(column, out var i)) return i;
                missing.Add($"column '{column}' (for {field}) is not in the header");
                return -1;
            }

            var columns = new Columns(
                Required(nameof(map.Invoice), map.Invoice),
                Required(nameof(map.Sku), map.Sku),
                Required(nameof(map.Quantity), map.Quantity),
                Required(nameof(map.OccurredAt), map.OccurredAt),
                Required(nameof(map.UnitPrice), map.UnitPrice),
                OptionalColumn(nameof(map.Description), map.Description),
                OptionalColumn(nameof(map.CustomerId), map.CustomerId),
                OptionalColumn(nameof(map.Country), map.Country));

            if (missing.Count == 0) return columns;
            problem = $"{string.Join("; ", missing)}. The header has: {string.Join(", ", header)}";
            return null;
        }
    }
}
