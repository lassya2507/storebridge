using System.Globalization;
using EdgeAgent.Csv;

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

    public static CsvParseResult<PosLine> Parse(
        Stream csv, PosColumnMap map, string storeId, string sourceFile, TimeZoneInfo storeTimeZone)
    {
        ArgumentNullException.ThrowIfNull(map);
        ArgumentNullException.ThrowIfNull(storeTimeZone);

        return CsvFile.Read<PosLine>(csv, storeId, sourceFile, (position, header) =>
        {
            var columns = Columns.Resolve(map, position, header, out var problem);
            if (columns is null)
            {
                return (null, problem);
            }

            // Per file: identical rows in one file are counted, so two identical scans stay two sales.
            var seen = new Dictionary<string, int>(StringComparer.Ordinal);
            return ((string[] fields, int row, out PosLine? line) =>
                TryMap(fields, columns, map, storeId, sourceFile, row, storeTimeZone, seen, out line), null);
        });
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
            IdempotencyKey: CsvFile.Sha256Hex($"{identity}{occurrence}"),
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
    private static string Identity(
        string storeId, string invoice, string sku, int quantity, decimal price, DateTimeOffset at) =>
        CsvFile.LengthPrefixed(
            storeId, invoice, sku,
            quantity.ToString(CultureInfo.InvariantCulture),
            CsvFile.Canonical(price),
            at.ToString("O", CultureInfo.InvariantCulture));

    private static string? Optional(string[] fields, int index) =>
        index < 0 || string.IsNullOrWhiteSpace(fields[index]) ? null : fields[index];

    /// <summary>Header positions of the mapped columns; -1 for an optional column not exported.</summary>
    private sealed record Columns(
        int Invoice, int Sku, int Quantity, int OccurredAt, int UnitPrice,
        int Description, int CustomerId, int Country)
    {
        public static Columns? Resolve(
            PosColumnMap map, IReadOnlyDictionary<string, int> position, string[] header, out string? problem)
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
