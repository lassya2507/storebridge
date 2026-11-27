using System.Net;
using System.Text;
using System.Text.Json;
using System.Web;

namespace EdgeAgent.Tests;

/// <summary>Stands in for item 4's outbox: keeps every read in memory, or fails on demand.</summary>
internal class FakeSink<T> : IRecordSink<T>
{
    public List<SourceRead<T>> Stored { get; } = [];

    public bool Fail { get; set; }

    public void Store(SourceRead<T> read)
    {
        if (Fail) throw new InvalidOperationException("disk full");
        Stored.Add(read);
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
