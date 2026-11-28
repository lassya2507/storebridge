using System.Globalization;
using System.Text.Json;
using EdgeAgent.Csv;

namespace EdgeAgent.Scheduling;

/// <summary>
/// One version of one staff shift in StoreBridge's own format, whatever scheduling system it came
/// from. When a shift changes (a call-out cancels it), the new version arrives with a new key.
/// Python equivalent: a <c>@dataclass(frozen=True)</c>.
/// </summary>
/// <param name="IdempotencyKey">Same version, same key: built from the store and every field the API gave.</param>
/// <param name="EmployeeId">The scheduling system's pseudonymous staff ID. Never written to logs.</param>
/// <param name="Status"><c>scheduled</c> or <c>cancelled</c>.</param>
/// <param name="UpdatedAtUtc">When the scheduling system last changed the shift, on its clock, not ours.</param>
public sealed record Shift(
    string IdempotencyKey,
    string StoreId,
    string ShiftId,
    string EmployeeId,
    string Role,
    DateTimeOffset StartsAtUtc,
    DateTimeOffset EndsAtUtc,
    string Status,
    DateTimeOffset UpdatedAtUtc) : IRecord;

/// <summary>
/// Turns one item of the API's JSON into a <see cref="Shift"/>, or says why it cannot be trusted.
/// The API is outside the agent's control, so every field is checked, never assumed.
/// </summary>
public static class ShiftMapper
{
    private const int MaxIdLength = 64;

    /// <returns>Null when <paramref name="shift"/> is set; otherwise the reason it is not.</returns>
    public static string? TryMap(JsonElement item, string storeId, out Shift? shift)
    {
        shift = null;
        if (item.ValueKind != JsonValueKind.Object)
        {
            return "not a JSON object";
        }

        // A local function. Python equivalent: a nested def. Only text values count, so a number
        // where text belongs is a problem, not something to convert.
        string? Text(string name) =>
            item.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

        var id = Text("shift_id");
        var employee = Text("employee_id");
        var role = Text("role");
        var status = Text("status");
        foreach (var (name, value) in new[] { ("shift_id", id), ("employee_id", employee), ("role", role) })
        {
            if (string.IsNullOrWhiteSpace(value) || value.Length > MaxIdLength)
            {
                return $"'{name}' is missing, blank or over {MaxIdLength} characters";
            }
        }
        if (Text("store_id") != storeId) return $"'store_id' is not this store ({storeId})";
        if (status is not ("scheduled" or "cancelled")) return "'status' is not 'scheduled' or 'cancelled'";
        if (!Timestamps.TryParseUtc(Text("starts_at"), out var starts)) return "'starts_at' is not a time with a zone";
        if (!Timestamps.TryParseUtc(Text("ends_at"), out var ends)) return "'ends_at' is not a time with a zone";
        if (!Timestamps.TryParseUtc(Text("updated_at"), out var updated)) return "'updated_at' is not a time with a zone";
        if (ends <= starts || ends - starts > TimeSpan.FromHours(24)) return "the shift ends before it starts, or lasts over 24 hours";

        var key = CsvFile.Sha256Hex(CsvFile.LengthPrefixed(
            storeId, id!, employee!, role!, status, Iso(starts), Iso(ends), Iso(updated)));
        shift = new Shift(key, storeId, id!, employee!, role!, starts, ends, status, updated);
        return null;
    }

    private static string Iso(DateTimeOffset utc) => utc.ToString("O", CultureInfo.InvariantCulture);
}
