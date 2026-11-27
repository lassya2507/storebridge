using System.Globalization;
using EdgeAgent.Csv;

namespace EdgeAgent.Sensors;

/// <summary>
/// Reads one sensor export (one reading per row) into canonical <see cref="SensorReading"/>s.
/// </summary>
/// <remarks>
/// Only readings that cannot be trusted as readings are quarantined: a blank asset or metric, a
/// value that is not a number, a time without a time zone, another store's ID, or a second,
/// different value for the same sensor, metric and moment. An extreme value is not bad data: a
/// cooler at 22 °C is an incident the alert rules must see, so no range check happens here.
/// No public cooler telemetry was found, so these rules come from the data's shape, not from a
/// real export (ADR 003).
/// </remarks>
public static class SensorCsvParser
{
    // A time must say which zone it is in: "Z" (UTC) or an offset such as +01:00.
    private static readonly string[] TimestampFormats =
    [
        "yyyy-MM-dd'T'HH:mm:ss'Z'", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'",
        "yyyy-MM-dd'T'HH:mm:sszzz", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz",
    ];

    public static CsvParseResult<SensorReading> Parse(Stream csv, SensorColumnMap map, string storeId, string sourceFile)
    {
        ArgumentNullException.ThrowIfNull(map);
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);

        return CsvFile.Read<SensorReading>(csv, storeId, sourceFile, (position, header) =>
        {
            var missing = new List<string>();
            int Find(string field, string column)
            {
                if (!string.IsNullOrWhiteSpace(column) && position.TryGetValue(column, out var i)) return i;
                missing.Add($"column '{column}' (for {field}) is not in the header");
                return -1;
            }

            var c = new Columns(
                Find(nameof(map.Timestamp), map.Timestamp), Find(nameof(map.StoreId), map.StoreId),
                Find(nameof(map.AssetId), map.AssetId), Find(nameof(map.Metric), map.Metric),
                Find(nameof(map.Value), map.Value));
            if (missing.Count > 0)
            {
                return (null, $"{string.Join("; ", missing)}. The header has: {string.Join(", ", header)}");
            }

            // Per file: the first value seen for each sensor, metric and moment, and its row.
            var seen = new Dictionary<string, (decimal Value, int Row)>(StringComparer.Ordinal);
            return ((string[] fields, int row, out SensorReading? reading) =>
                TryMap(fields, c, map, storeId, sourceFile, row, seen, out reading), null);
        });
    }

    private static string? TryMap(
        string[] f, Columns c, SensorColumnMap map, string storeId, string sourceFile, int row,
        Dictionary<string, (decimal Value, int Row)> seen, out SensorReading? reading)
    {
        reading = null;
        var store = f[c.StoreId];
        var asset = f[c.AssetId];
        var metric = f[c.Metric];
        if (store != storeId) return $"'{map.StoreId}' is '{store}', not this store ({storeId})";
        if (string.IsNullOrWhiteSpace(asset)) return $"'{map.AssetId}' is blank";
        if (string.IsNullOrWhiteSpace(metric)) return $"'{map.Metric}' is blank";

        if (!DateTimeOffset.TryParseExact(f[c.Timestamp], TimestampFormats, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal, out var at))
            return $"'{map.Timestamp}' value '{f[c.Timestamp]}' is not a time with a zone (…Z or …+01:00)";
        at = at.ToUniversalTime();

        // decimal rejects "NaN" and "Infinity", which a float parser would accept.
        if (!decimal.TryParse(f[c.Value], NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint,
                CultureInfo.InvariantCulture, out var value))
            return $"'{map.Value}' value '{f[c.Value]}' is not a number";

        var moment = CsvFile.LengthPrefixed(storeId, asset, metric, at.ToString("O", CultureInfo.InvariantCulture));
        if (seen.TryGetValue(moment, out var first) && first.Value != value)
            return $"row {first.Row} already has {CsvFile.Canonical(first.Value)} for this sensor, metric and time";
        seen.TryAdd(moment, (value, row));

        reading = new SensorReading(
            IdempotencyKey: CsvFile.Sha256Hex(moment + CsvFile.LengthPrefixed(CsvFile.Canonical(value))),
            StoreId: storeId,
            AssetId: asset,
            Metric: metric,
            Value: value,
            OccurredAtUtc: at,
            SourceFile: sourceFile,
            SourceRow: row);
        return null;
    }

    private sealed record Columns(int Timestamp, int StoreId, int AssetId, int Metric, int Value);
}
