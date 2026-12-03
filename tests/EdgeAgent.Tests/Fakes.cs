using System.Collections.Concurrent;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Web;
using EdgeAgent.FileDrop;
using EdgeAgent.Sending;

namespace EdgeAgent.Tests;

/// <summary>
/// Stands in for Kafka in sender tests: acknowledges every message unless <see cref="Answer"/> says
/// otherwise for a given send (numbered from 1 across every publisher made).
/// </summary>
internal sealed class FakePublishers
{
    private int _sends;

    /// <summary>The task one send returns instead of an acknowledgement; null to acknowledge it.</summary>
    public Func<int, Task?> Answer { get; set; } = _ => null;

    /// <summary>Every message acknowledged, in the order sent.</summary>
    public ConcurrentQueue<(string Key, JsonElement Message)> Acknowledged { get; } = new();

    /// <summary>Each acknowledged message's <c>traceparent</c> header, by the event key in its envelope (ADR 020).</summary>
    public ConcurrentDictionary<string, string?> TraceParents { get; } = new();

    /// <summary>The span current when each message was published, by event key: a send belongs to no one file's span.</summary>
    public ConcurrentDictionary<string, string?> CurrentSpans { get; } = new();

    public int Made { get; private set; }

    public int Sends => Volatile.Read(ref _sends);

    public IEventPublisher New()
    {
        Made++;
        return new Publisher(this);
    }

    private sealed class Publisher(FakePublishers all) : IEventPublisher
    {
        public async Task PublishAsync(string key, byte[] value, string? traceParent = null)
        {
            if (all.Answer(Interlocked.Increment(ref all._sends)) is { } answer)
            {
                await answer;
            }
            var message = JsonDocument.Parse(value).RootElement.Clone();
            all.TraceParents[message.GetProperty("Key").GetString()!] = traceParent;
            all.CurrentSpans[message.GetProperty("Key").GetString()!] = System.Diagnostics.Activity.Current?.Id;
            all.Acknowledged.Enqueue((key, message));
        }

        public void Dispose()
        {
        }
    }
}

/// <summary>
/// Stands in for the outbox in file-connector tests: keeps every save in memory, or fails on
/// demand. A new connector over the same fake is a restart: its ledger is rebuilt from the entries.
/// </summary>
internal sealed class FakeFileStore<T> : IFileStore<T> where T : IRecord
{
    /// <summary>Every read saved, in order. Saves with nothing read (a duplicate, a refused file) are only in <see cref="Entries"/>.</summary>
    public List<SourceRead<T>> Stored { get; } = [];

    public List<LedgerEntry> Entries { get; } = [];

    public bool Fail { get; set; }

    public IReadOnlyList<LedgerEntry> LedgerEntries() => [.. Entries];

    public void Save(LedgerEntry entry, SourceRead<T>? read)
    {
        if (Fail) throw new InvalidOperationException("disk full");
        Entries.Add(entry);
        if (read is not null) Stored.Add(read);
    }
}

/// <summary>Stands in for the outbox in scheduling tests: keeps the pages and the last state, or fails on demand.</summary>
internal sealed class FakeSyncStore<T> : ISyncStore<T> where T : IRecord
{
    public List<SourceRead<T>> Stored { get; } = [];

    /// <summary>The state last saved. A test may set it, as if an earlier run had saved it.</summary>
    public string? State { get; set; }

    public bool Fail { get; set; }

    public string? LoadState() => State;

    public void Save(string state, SourceRead<T>? page)
    {
        if (Fail) throw new InvalidOperationException("disk full");
        State = state;
        if (page is not null) Stored.Add(page);
    }
}

/// <summary>
/// An in-memory scheduling API with the real one's contract: items in the order given (tests add
/// them in (updated_at, shift_id) order unless they mean not to), <c>updated_since</c>, paging.
/// Python equivalent: a stub transport for an <c>httpx.Client</c>.
/// </summary>
internal sealed class FakeSchedulingApi : HttpMessageHandler
{
    public List<string> Shifts { get; } = [];

    public List<Uri> Requests { get; } = [];

    /// <summary>A canned answer for request number n (1-based) instead of the normal one; null to answer normally.</summary>
    public Func<int, HttpResponseMessage?>? Override { get; set; }

    public static string Shift(int n, string updatedAt, string status = "scheduled", string store = "STORE-001") =>
        $$"""{"shift_id":"SH-{{n:D3}}","store_id":"{{store}}","employee_id":"EMP-{{n:D3}}","role":"cashier","starts_at":"2026-11-23T14:00:00+00:00","ends_at":"2026-11-23T22:00:00+00:00","status":"{{status}}","updated_at":"{{updatedAt}}"}""";

    public static HttpResponseMessage Json(string body, HttpStatusCode status = HttpStatusCode.OK) =>
        new(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        Requests.Add(request.RequestUri!);
        if (Override?.Invoke(Requests.Count) is { } canned)
        {
            return Task.FromResult(canned);
        }

        var query = HttpUtility.ParseQueryString(request.RequestUri!.Query);
        var limit = int.Parse(query["limit"]!, System.Globalization.CultureInfo.InvariantCulture);
        var since = query["updated_since"];
        var offset = query["cursor"] is { } cursor ? int.Parse(cursor, System.Globalization.CultureInfo.InvariantCulture) : 0;
        var matching = Shifts.Where(s => since is null || string.CompareOrdinal(UpdatedAt(s), since) >= 0).ToList();
        var page = matching.Skip(offset).Take(limit);
        var next = offset + limit < matching.Count ? $"\"{offset + limit}\"" : "null";
        return Task.FromResult(Json($$"""{"data":[{{string.Join(",", page)}}],"next_cursor":{{next}}}"""));
    }

    private static string UpdatedAt(string item)
    {
        using var doc = JsonDocument.Parse(item);
        return doc.RootElement.TryGetProperty("updated_at", out var v) ? v.GetString() ?? "" : "";
    }
}
