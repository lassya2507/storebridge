using System.Globalization;

namespace CloudService.Dashboard;

/// <summary>
/// When the store trades, on its own clock (ADR 016, decision 10). The sales panel shows the store's
/// latest trading day, and names a half hour with no sales only while the store was open, so a night
/// it was closed is never taken for a missing export. Python equivalent: a frozen dataclass holding
/// a <c>zoneinfo.ZoneInfo</c> and two <c>datetime.timedelta</c>s.
/// </summary>
/// <param name="Opens">From the start of the day: on the half hour.</param>
/// <param name="Closes">From the start of the day, after <paramref name="Opens"/>; 24:00 is the day's end.</param>
public sealed record TradingHours(TimeZoneInfo Zone, TimeSpan Opens, TimeSpan Closes)
{
    /// <summary>Reads the settings ("Europe/London", "07:00", "22:00"), or says what is wrong with them.</summary>
    public static TradingHours? Parse(string? zone, string? opens, string? closes, out string? problem)
    {
        problem = null;
        if (string.IsNullOrWhiteSpace(zone) || !TimeZoneInfo.TryFindSystemTimeZoneById(zone, out var tz))
        {
            problem = $"StoreTimeZone '{zone}' is not a time zone this machine knows (an IANA name such as Europe/London)";
            return null;
        }
        if (Time(opens) is not { } open || Time(closes) is not { } close)
        {
            problem = $"Opens '{opens}' and Closes '{closes}' must be HH:mm on the half hour, from 00:00 to 24:00";
            return null;
        }
        if (close <= open)
        {
            problem = $"Closes ({closes}) must be after Opens ({opens}); hours past midnight are not supported";
            return null;
        }
        return new TradingHours(tz, open, close);
    }

    private static TimeSpan? Time(string? text) =>
        text is { Length: 5 } && text[2] == ':'
        && int.TryParse(text.AsSpan(0, 2), NumberStyles.None, CultureInfo.InvariantCulture, out var h)
        && int.TryParse(text.AsSpan(3, 2), NumberStyles.None, CultureInfo.InvariantCulture, out var m)
        && m is 0 or 30 && (h < 24 || (h == 24 && m == 0))
            ? new TimeSpan(h, m, 0)
            : null;

    /// <summary>The trading day an instant falls on, by the store's clock.</summary>
    public DateOnly DayOf(DateTimeOffset at) => DateOnly.FromDateTime(TimeZoneInfo.ConvertTime(at, Zone).DateTime);

    /// <summary>
    /// A time on the store's clock on that day, as an instant. A time the clock skipped when it went
    /// forward becomes the first time after it that the clock showed.
    /// </summary>
    public DateTimeOffset At(DateOnly day, TimeSpan time)
    {
        var local = day.ToDateTime(TimeOnly.MinValue) + time;
        while (Zone.IsInvalidTime(local))
        {
            local = local.AddMinutes(30);
        }
        return new DateTimeOffset(TimeZoneInfo.ConvertTimeToUtc(local, Zone), TimeSpan.Zero);
    }
}
