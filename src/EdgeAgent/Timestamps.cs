using System.Globalization;

namespace EdgeAgent;

/// <summary>The rule every source's times follow: a time must say its zone, and is kept in UTC.</summary>
public static class Timestamps
{
    // "Z" (UTC) or an offset such as +01:00. A time without either is refused, never guessed.
    private static readonly string[] Formats =
    [
        "yyyy-MM-dd'T'HH:mm:ss'Z'", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'",
        "yyyy-MM-dd'T'HH:mm:sszzz", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz",
    ];

    /// <summary>
    /// Parses an ISO 8601 time that carries its zone and returns it converted to UTC (offset zero).
    /// Python equivalent: <c>datetime.fromisoformat(text).astimezone(timezone.utc)</c>, refusing
    /// naive times.
    /// </summary>
    public static bool TryParseUtc(string? text, out DateTimeOffset utc)
    {
        if (DateTimeOffset.TryParseExact(text, Formats, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var at))
        {
            utc = at.ToUniversalTime();
            return true;
        }
        utc = default;
        return false;
    }
}
