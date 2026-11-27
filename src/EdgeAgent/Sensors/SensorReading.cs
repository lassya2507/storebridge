using EdgeAgent.Csv;

namespace EdgeAgent.Sensors;

/// <summary>
/// One sensor reading in StoreBridge's own format, whatever device or gateway produced it.
/// Python equivalent: a <c>@dataclass(frozen=True)</c>.
/// </summary>
/// <param name="IdempotencyKey">
/// Same reading, same key: built from store, asset, metric, time and value. A sensor gives one
/// value per instant, so an exact repeat is the same reading, not a second one.
/// </param>
/// <param name="Metric">What was measured, unit included, e.g. <c>air_temperature_c</c>.</param>
public sealed record SensorReading(
    string IdempotencyKey,
    string StoreId,
    string AssetId,
    string Metric,
    decimal Value,
    DateTimeOffset OccurredAtUtc,
    string SourceFile,
    int SourceRow) : IFileRecord;

/// <summary>
/// Which column of a sensor export holds each field. The defaults are the simulator's shape (long
/// format: one reading per row). A gateway that names a column differently is fixed in
/// configuration, not code. Every column here is required.
/// </summary>
public sealed class SensorColumnMap
{
    public string Timestamp { get; set; } = "timestamp";
    public string StoreId { get; set; } = "store_id";
    public string AssetId { get; set; } = "asset_id";
    public string Metric { get; set; } = "metric";
    public string Value { get; set; } = "value";
}
