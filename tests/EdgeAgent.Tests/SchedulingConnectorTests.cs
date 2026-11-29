using System.Globalization;
using System.Net;
using EdgeAgent.Scheduling;
using Microsoft.Extensions.Time.Testing;
using static EdgeAgent.Tests.FakeSchedulingApi;

namespace EdgeAgent.Tests;

/// <summary>The connector against an in-memory API; retries and tokens are tested separately.</summary>
public sealed class SchedulingConnectorTests : IDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 23, 12, 0, 0, TimeSpan.Zero));
    private readonly FakeSchedulingApi _api = new();
    private readonly FakeSyncStore<Shift> _store = new();
    private readonly ListLogger<SchedulingConnector> _logger = new();
    private readonly SchedulingApiOptions _options = new() { PageSize = 2, PollEverySeconds = 300, LookbackSeconds = 300 };

    public void Dispose() => _api.Dispose();

    private SchedulingConnector NewConnector() => new(
        () => new HttpClient(_api, disposeHandler: false) { BaseAddress = new Uri("https://scheduling.test/") },
        _store, _options, "STORE-001", _time, _logger);

    private static DateTimeOffset At(string utc) => DateTimeOffset.Parse(utc, CultureInfo.InvariantCulture);

    private List<string> StoredIds() => [.. _store.Stored.SelectMany(s => s.Records).Select(r => r.ShiftId)];

    private async Task NextPollAsync(SchedulingConnector connector)
    {
        _time.Advance(TimeSpan.FromSeconds(_options.PollEverySeconds));
        await connector.PollAsync(Ct);
    }

    [Fact]
    public async Task The_first_poll_follows_every_page_and_stores_each_shift_once()
    {
        _api.Shifts.AddRange([Shift(1, "2026-11-16T17:00:00Z"), Shift(2, "2026-11-16T17:00:00Z"), Shift(3, "2026-11-23T09:12:00Z")]);
        var connector = NewConnector();

        await connector.PollAsync(Ct);

        Assert.Equal(2, _api.Requests.Count); // three shifts, two per page
        Assert.DoesNotContain("updated_since", _api.Requests[0].Query, StringComparison.Ordinal);
        Assert.Equal(["SH-001", "SH-002", "SH-003"], StoredIds());
        Assert.Equal(At("2026-11-23T09:12:00Z"), connector.State.Watermark);
    }

    [Fact]
    public async Task A_later_poll_asks_only_for_changes_and_skips_what_the_lookback_returns_again()
    {
        _api.Shifts.AddRange([Shift(1, "2026-11-23T09:00:00Z"), Shift(2, "2026-11-23T09:12:00Z")]);
        var connector = NewConnector();
        await connector.PollAsync(Ct);

        _api.Shifts.Add(Shift(1, "2026-11-23T10:05:00Z", status: "cancelled")); // a call-out: a new version of shift 1
        _api.Requests.Clear();
        await NextPollAsync(connector);

        // The watermark, 09:12, minus the five-minute lookback.
        Assert.Contains("updated_since=2026-11-23T09%3A07%3A00Z", _api.Requests[0].Query, StringComparison.Ordinal);
        var later = Assert.Single(_store.Stored[1].Records); // shift 2 came back in the overlap and was skipped
        Assert.Equal(("SH-001", "cancelled"), (later.ShiftId, later.Status));
    }

    [Fact]
    public async Task It_asks_the_API_once_per_poll_interval_not_on_every_tick()
    {
        var connector = NewConnector();
        await connector.PollAsync(Ct);

        _time.Advance(TimeSpan.FromSeconds(299));
        await connector.PollAsync(Ct);
        Assert.Single(_api.Requests);

        _time.Advance(TimeSpan.FromSeconds(1));
        await connector.PollAsync(Ct);
        Assert.Equal(2, _api.Requests.Count);
    }

    [Fact]
    public async Task A_bad_shift_is_quarantined_once_and_the_rest_are_stored()
    {
        _api.Shifts.AddRange([Shift(1, "2026-11-23T09:00:00Z"), Shift(2, "2026-11-23T09:01:00Z", store: "STORE-002"), Shift(3, "2026-11-23T09:02:00Z")]);
        var connector = NewConnector();
        await connector.PollAsync(Ct);
        await NextPollAsync(connector); // the lookback returns all three again

        Assert.Equal(["SH-001", "SH-003"], StoredIds());
        var bad = Assert.Single(_store.Stored.SelectMany(s => s.Quarantined));
        Assert.Contains("'store_id' is not this store", bad.Reason, StringComparison.Ordinal);
        Assert.Contains("SH-002", bad.Content, StringComparison.Ordinal); // the raw item, for store IT to see
        Assert.DoesNotContain(_logger.Entries, e => e.Contains("EMP-", StringComparison.Ordinal)); // staff IDs never logged
    }

    [Fact]
    public async Task A_bad_shift_is_quarantined_whole_however_long_it_is()
    {
        var item = FakeSchedulingApi.Shift(1, "2026-11-23T09:00:00Z").Replace("\"cashier\"", $"\"{new string('x', 5_000)}\"", StringComparison.Ordinal);
        _api.Shifts.Add(item);

        await NewConnector().PollAsync(Ct);

        var bad = Assert.Single(_store.Stored.SelectMany(s => s.Quarantined));
        Assert.Equal(item, bad.Content); // nothing cut: the outbox stores big content in parts
    }

    [Fact]
    public async Task A_failure_part_way_keeps_the_pages_already_stored()
    {
        _api.Shifts.AddRange([Shift(1, "2026-11-23T09:00:00Z"), Shift(2, "2026-11-23T09:01:00Z"), Shift(3, "2026-11-23T09:02:00Z")]);
        _api.Override = n => n == 2 ? new HttpResponseMessage(HttpStatusCode.ServiceUnavailable) : null;
        var connector = NewConnector();

        await Assert.ThrowsAsync<HttpRequestException>(() => connector.PollAsync(Ct));
        Assert.Equal(At("2026-11-23T09:01:00Z"), connector.State.Watermark); // page 1 is stored and remembered

        _api.Override = null;
        await NextPollAsync(connector);
        Assert.Equal(["SH-001", "SH-002", "SH-003"], StoredIds()); // nothing twice, nothing lost
    }

    [Fact]
    public async Task If_storing_fails_the_watermark_does_not_move()
    {
        _api.Shifts.Add(Shift(1, "2026-11-23T09:00:00Z"));
        _store.Fail = true; // e.g. the disk is full
        var connector = NewConnector();

        await Assert.ThrowsAsync<InvalidOperationException>(() => connector.PollAsync(Ct));

        Assert.Null(connector.State.Watermark); // not even in memory
        Assert.Null(_store.State);
    }

    [Fact]
    public async Task After_a_restart_it_carries_on_from_its_saved_state()
    {
        _api.Shifts.AddRange([Shift(1, "2026-11-23T09:00:00Z"), Shift(2, "2026-11-23T09:01:00Z")]);
        await NewConnector().PollAsync(Ct);
        _api.Requests.Clear();

        await NewConnector().PollAsync(Ct); // a new process, the same outbox

        Assert.Contains("updated_since=", _api.Requests[0].Query, StringComparison.Ordinal);
        Assert.Equal(["SH-001", "SH-002"], StoredIds());
    }

    [Fact]
    public async Task An_unreadable_saved_state_means_a_full_sync_not_a_crash()
    {
        _store.State = "{half a wri"; // e.g. saved by an agent whose state had another shape
        _api.Shifts.Add(Shift(1, "2026-11-23T09:00:00Z"));

        await NewConnector().PollAsync(Ct);

        Assert.DoesNotContain("updated_since", _api.Requests[0].Query, StringComparison.Ordinal);
        Assert.Equal(["SH-001"], StoredIds());
        Assert.Contains(_logger.Entries, e => e.Contains("unreadable; syncing from the start", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Shifts_out_of_order_are_refused_and_the_watermark_does_not_move()
    {
        _api.Shifts.AddRange([Shift(2, "2026-11-23T10:00:00Z"), Shift(1, "2026-11-23T09:00:00Z")]);
        var connector = NewConnector();

        await Assert.ThrowsAsync<InvalidDataException>(() => connector.PollAsync(Ct));

        Assert.Null(connector.State.Watermark);
        Assert.Empty(_store.Stored);
    }

    [Theory]
    [InlineData("""{"next_cursor":null}""")]
    [InlineData("""{"data":{},"next_cursor":null}""")]
    [InlineData("""{"data":[],"next_cursor":5}""")]
    [InlineData("""{"data":[],"next_cursor":""}""")]
    [InlineData("""not json""")]
    public async Task A_malformed_answer_fails_the_poll_and_stores_nothing(string body)
    {
        _api.Override = _ => Json(body);

        await Assert.ThrowsAsync<InvalidDataException>(() => NewConnector().PollAsync(Ct));
        Assert.Empty(_store.Stored);
    }

    /// <summary>
    /// A proxy's login page answers 200 as text/html. That is refused on its content type, before
    /// any parsing; the "not json" case above is labelled JSON and fails to parse.
    /// </summary>
    [Fact]
    public async Task An_answer_not_labelled_as_JSON_is_refused()
    {
        _api.Override = _ => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent("<html>login</html>") };

        await Assert.ThrowsAsync<InvalidDataException>(() => NewConnector().PollAsync(Ct));
    }

    [Fact]
    public async Task The_same_cursor_twice_stops_the_poll_instead_of_looping()
    {
        _api.Override = _ => Json("""{"data":[],"next_cursor":"again"}""");

        await Assert.ThrowsAsync<InvalidDataException>(() => NewConnector().PollAsync(Ct));
        Assert.Equal(2, _api.Requests.Count);
    }

    [Fact]
    public async Task It_stops_at_the_page_limit_and_fetches_the_rest_next_poll()
    {
        _options.MaxPagesPerPoll = 1;
        _api.Shifts.AddRange([Shift(1, "2026-11-23T09:00:00Z"), Shift(2, "2026-11-23T09:01:00Z"), Shift(3, "2026-11-23T09:02:00Z")]);
        var connector = NewConnector();

        await connector.PollAsync(Ct);
        Assert.Equal(["SH-001", "SH-002"], StoredIds());
        Assert.Contains(_logger.Entries, e => e.Contains("stopped after 1 pages", StringComparison.Ordinal));

        await NextPollAsync(connector);
        Assert.Equal(["SH-001", "SH-002", "SH-003"], StoredIds());
        Assert.Null(connector.State.Cursor); // finished: the next poll asks for changes again
    }

    /// <summary>
    /// A whole rota published at one instant: more shifts share the watermark's time than one poll
    /// may fetch. Starting each poll from the watermark again would re-read the same pages forever.
    /// </summary>
    [Fact]
    public async Task A_backlog_larger_than_one_poll_still_gets_through()
    {
        _options.MaxPagesPerPoll = 1;
        _api.Shifts.AddRange(Enumerable.Range(1, 7).Select(n => Shift(n, "2026-11-16T17:00:00Z")));
        var connector = NewConnector();

        await connector.PollAsync(Ct);
        for (var poll = 0; poll < 3; poll++) await NextPollAsync(connector);

        Assert.Equal(Enumerable.Range(1, 7).Select(n => $"SH-{n:D3}"), StoredIds());
    }

    [Fact]
    public async Task A_saved_cursor_the_API_no_longer_accepts_is_forgotten()
    {
        _options.MaxPagesPerPoll = 1;
        _api.Shifts.AddRange([Shift(1, "2026-11-23T09:00:00Z"), Shift(2, "2026-11-23T09:01:00Z"), Shift(3, "2026-11-23T09:02:00Z")]);
        var connector = NewConnector();
        await connector.PollAsync(Ct);
        Assert.NotNull(connector.State.Cursor);

        _api.Override = n => n == 2 ? Json("""{"error":"invalid_request"}""", HttpStatusCode.BadRequest) : null;
        await Assert.ThrowsAsync<HttpRequestException>(() => NextPollAsync(connector));
        Assert.Null(connector.State.Cursor);

        _api.Override = null;
        await NextPollAsync(connector); // from the watermark again: the overlap fills this poll's one page
        await NextPollAsync(connector); // and the poll after resumes past it
        Assert.Equal(["SH-001", "SH-002", "SH-003"], StoredIds());
    }
}
