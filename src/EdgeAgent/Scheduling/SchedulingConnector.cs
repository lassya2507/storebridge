using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Text.Json;
using EdgeAgent.Csv;

namespace EdgeAgent.Scheduling;

/// <summary>What the connector remembers between polls, saved in the outbox as JSON.</summary>
/// <param name="Watermark">The latest <c>updated_at</c> stored so far, on the API's clock; null before the first sync.</param>
/// <param name="Recent">
/// Keys stored within the lookback before the watermark, each with its <c>updated_at</c>, so what
/// the overlap returns again is recognised and not stored twice.
/// </param>
/// <param name="Cursor">
/// Where a sync stopped at the page limit, with the <paramref name="CursorSince"/> it was asked
/// with. The next poll resumes there, so a backlog bigger than one poll still gets through.
/// </param>
public sealed record SyncState(
    DateTimeOffset? Watermark, IReadOnlyDictionary<string, DateTimeOffset> Recent,
    string? Cursor = null, DateTimeOffset? CursorSince = null)
{
    public static readonly SyncState Empty = new(null, new Dictionary<string, DateTimeOffset>());
}

/// <summary>
/// Pulls staff shifts from the store's scheduling API: only what changed since the last poll,
/// page by page, saving each page with the sync state it moves to, in one transaction.
/// </summary>
/// <remarks>
/// It asks for changes since the watermark minus a lookback, because a server can stamp a change
/// with a time slightly before one it has already returned (a slow write). Versions that overlap
/// returns again are recognised by key and skipped. The API promises (updated_at, shift_id) order,
/// and the watermark is only safe if that holds, so a page out of order is refused, not trusted.
/// </remarks>
public sealed class SchedulingConnector : IConnector
{
    public const string ConnectorName = "Scheduling";

    /// <summary>Named on stored shifts and quarantine entries.</summary>
    public const string Source = "scheduling-api";

    private const int MaxCursorLength = 1024;

    private readonly Func<HttpClient> _newClient;
    private readonly ISyncStore<Shift> _store;
    private readonly SchedulingApiOptions _options;
    private readonly string _storeId;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private SyncState _state;
    private DateTimeOffset _nextPollAt = DateTimeOffset.MinValue;

    /// <param name="newClient">A client for the API, with token, retries and timeouts in its pipeline.</param>
    /// <param name="store">Where each page and the sync state after it are saved; the state is loaded from it.</param>
    public SchedulingConnector(
        Func<HttpClient> newClient, ISyncStore<Shift> store, SchedulingApiOptions options, string storeId,
        TimeProvider time, ILogger logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        _newClient = newClient ?? throw new ArgumentNullException(nameof(newClient));
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _storeId = storeId;
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _state = Load(store.LoadState(), logger);
    }

    public string Name => ConnectorName;

    public SyncState State => _state;

    private string Endpoint => $"v1/stores/{Uri.EscapeDataString(_storeId)}/shifts";

    private TimeSpan Lookback => TimeSpan.FromSeconds(_options.LookbackSeconds);

    public async Task PollAsync(CancellationToken cancellationToken)
    {
        var now = _time.GetUtcNow();
        if (now < _nextPollAt)
        {
            return;
        }
        // Set first: a failing API is asked again after the poll interval, not on every tick.
        _nextPollAt = now + TimeSpan.FromSeconds(_options.PollEverySeconds);

        // An unfinished sync resumes at its cursor; otherwise ask for changes since the watermark,
        // minus the lookback.
        var resuming = _state.Cursor is not null;
        var since = resuming ? _state.CursorSince : _state.Watermark - Lookback;
        var cursor = _state.Cursor;
        (DateTimeOffset At, string Id)? last = null;
        int pages = 0, stored = 0, quarantined = 0, skipped = 0;
        using var client = _newClient();
        do
        {
            if (++pages > _options.MaxPagesPerPoll)
            {
                Save(_state with { Cursor = cursor, CursorSince = since }, page: null);
                _logger.LogWarning("{Name}: stopped after {Pages} pages; the next poll carries on from there", Name, _options.MaxPagesPerPoll);
                break;
            }

            IReadOnlyList<JsonElement> items;
            string? next;
            var asked = DateTimeOffset.UtcNow;
            try
            {
                (items, next) = await GetPageAsync(client, since, cursor, cancellationToken).ConfigureAwait(false);
            }
            catch (HttpRequestException e) when (resuming && pages == 1 && e.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Gone)
            {
                // A saved cursor can expire. Forget it; the next poll starts again from the watermark.
                Save(_state with { Cursor = null, CursorSince = null }, page: null);
                throw;
            }
            if (next is not null && next == cursor)
            {
                throw new InvalidDataException("the scheduling API returned the same cursor twice");
            }

            var page = Map(items, firstRow: stored + quarantined + skipped + 1, ref last);
            // A trace per page that brought something (ADR 020), from when it was asked for; a quiet
            // poll makes none. Its shifts are saved inside it, so each keeps its context.
            using (var span = page.Shifts.Count + page.Quarantined.Count == 0 ? null
                : Tracing.Source.StartActivity("read API page", ActivityKind.Client, parentContext: default, startTime: asked))
            {
                span?.SetTag("storebridge.connector", Name).SetTag("storebridge.records", page.Shifts.Count)
                    .SetTag("storebridge.quarantined", page.Quarantined.Count);
                // The page's shifts and the state they move the sync to, in one transaction.
                Save(Advance(_state, page, last?.At), new SourceRead<Shift>(Source, page.Shifts, page.Quarantined, ResolvedCutOffRow: null));
            }
            (stored, quarantined, skipped) = (stored + page.Shifts.Count, quarantined + page.Quarantined.Count, skipped + page.Skipped);
            cursor = next;
        }
        while (cursor is not null);

        // Counts only: shift contents (staff IDs) stay out of the logs.
        _logger.Log(quarantined == 0 ? LogLevel.Information : LogLevel.Warning,
            "{Name}: {Stored} shift versions stored, {Quarantined} quarantined, {Skipped} already stored",
            Name, stored, quarantined, skipped);
    }

    private sealed record MappedPage(IReadOnlyList<Shift> Shifts, IReadOnlyList<QuarantinedRow> Quarantined, int Skipped);

    private MappedPage Map(IReadOnlyList<JsonElement> items, int firstRow, ref (DateTimeOffset At, string Id)? last)
    {
        var shifts = new List<Shift>();
        var bad = new List<QuarantinedRow>();
        var skipped = 0;
        for (var i = 0; i < items.Count; i++)
        {
            var reason = ShiftMapper.TryMap(items[i], _storeId, out var shift);
            if (shift is null)
            {
                // Whole, as the API sent it; the outbox stores big content in parts (ADR 012). Keyed by
                // content and reason, not position: the same bad item can come back anywhere in a later page.
                var content = items[i].GetRawText();
                var key = CsvFile.Sha256Hex(CsvFile.LengthPrefixed(_storeId, Source, content, reason!));
                if (_state.Recent.ContainsKey(key)) skipped++;
                else bad.Add(new QuarantinedRow(firstRow + i, content, reason!, key));
                continue;
            }

            if (last is { } previous && (shift.UpdatedAtUtc < previous.At
                || (shift.UpdatedAtUtc == previous.At && string.CompareOrdinal(shift.ShiftId, previous.Id) < 0)))
            {
                throw new InvalidDataException("the scheduling API returned shifts out of (updated_at, shift_id) order");
            }
            last = (shift.UpdatedAtUtc, shift.ShiftId);

            if (_state.Recent.ContainsKey(shift.IdempotencyKey)) skipped++;
            else shifts.Add(shift);
        }
        return new MappedPage(shifts, bad, skipped);
    }

    private SyncState Advance(SyncState state, MappedPage page, DateTimeOffset? lastUpdated)
    {
        var watermark = lastUpdated is { } at && (state.Watermark is not { } w || at > w) ? at : state.Watermark;
        var recent = new Dictionary<string, DateTimeOffset>(state.Recent);
        foreach (var shift in page.Shifts)
        {
            recent[shift.IdempotencyKey] = shift.UpdatedAtUtc;
        }
        foreach (var row in page.Quarantined)
        {
            recent[row.Key] = watermark ?? _time.GetUtcNow(); // its own time may be the bad field
        }
        if (watermark is { } mark)
        {
            foreach (var old in recent.Where(kv => kv.Value < mark - Lookback).Select(kv => kv.Key).ToList())
            {
                recent.Remove(old); // older than anything the next request can return
            }
        }
        return new SyncState(watermark, recent);
    }

    private async Task<(IReadOnlyList<JsonElement> Items, string? Next)> GetPageAsync(
        HttpClient client, DateTimeOffset? since, string? cursor, CancellationToken cancellationToken)
    {
        var query = new List<string> { $"limit={_options.PageSize}" };
        if (since is { } s)
        {
            query.Add("updated_since=" + Uri.EscapeDataString(s.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)));
        }
        if (cursor is not null)
        {
            query.Add("cursor=" + Uri.EscapeDataString(cursor));
        }

        // Retries, Retry-After, timeouts and the token all happen inside the client's pipeline;
        // what reaches here is the final answer.
        using var response = await client.GetAsync(new Uri($"{Endpoint}?{string.Join('&', query)}", UriKind.Relative), cancellationToken)
            .ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            throw new HttpRequestException($"the scheduling API answered {(int)response.StatusCode}", null, response.StatusCode);
        }
        if (response.Content.Headers.ContentType?.MediaType != "application/json")
        {
            throw new InvalidDataException("the scheduling API did not answer with JSON");
        }

        var bytes = await response.Content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var document = JsonDocument.Parse(bytes);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object
                || !root.TryGetProperty("data", out var data) || data.ValueKind != JsonValueKind.Array)
            {
                throw new InvalidDataException("the scheduling API's answer has no 'data' list");
            }
            var next = root.TryGetProperty("next_cursor", out var n) ? n.ValueKind switch
            {
                JsonValueKind.String => n.GetString(),
                JsonValueKind.Null => null,
                _ => throw new InvalidDataException("'next_cursor' is neither text nor null"),
            } : null;
            if (next is { Length: 0 or > MaxCursorLength })
            {
                throw new InvalidDataException("'next_cursor' is empty or too long");
            }
            // Clone: each item must outlive the document it was parsed from.
            return ([.. data.EnumerateArray().Select(item => item.Clone())], next);
        }
        catch (JsonException e)
        {
            throw new InvalidDataException("the scheduling API's answer is not valid JSON", e);
        }
    }

    private static SyncState Load(string? json, ILogger logger)
    {
        if (json is null)
        {
            return SyncState.Empty;
        }
        try
        {
            var state = JsonSerializer.Deserialize<SyncState>(json);
            return state is { Recent: not null } ? state : SyncState.Empty;
        }
        catch (JsonException)
        {
            // Unsure means start over: everything is fetched again and the keys absorb the repeats.
            logger.LogWarning("Scheduling: the saved sync state is unreadable; syncing from the start");
            return SyncState.Empty;
        }
    }

    /// <summary>
    /// Saves the state, with the page that moved it if there is one, then adopts it. If saving
    /// throws, the connector keeps the state it had: memory never gets ahead of the outbox.
    /// </summary>
    private void Save(SyncState state, SourceRead<Shift>? page)
    {
        _store.Save(JsonSerializer.Serialize(state), page);
        _state = state;
    }
}
