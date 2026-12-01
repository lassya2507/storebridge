using System.Net;
using System.Net.Http.Json;
using System.Reflection;
using System.Text.Json;
using System.Threading.Channels;
using CloudService.Alerts;
using CloudService.Dashboard;
using CloudService.Storage;
using EdgeAgent.Sending;
using EdgeAgent.Storage;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace CloudService.Tests;

/// <summary>
/// The live part of the dashboard (ADR 016, decision 4): a committed alert rings its own store's open
/// pages and no other's; the hub needs a session, a same-site origin and WebSockets, and ends with the
/// session; the listener rings at most once a second, never sits in a transaction, and after losing
/// its connection reconnects and rings every page. Each page is SignalR's .NET client, connected as a
/// browser on the dashboard's own site.
/// </summary>
public sealed partial class DashboardTests
{
    private const string SameSite = "http://localhost"; // the test server's own origin
    private static readonly TimeSpan Heard = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Quiet = TimeSpan.FromSeconds(1.5);

    private readonly List<HubConnection> _hubs = [];
    private long _offset;

    [Fact]
    public async Task A_committed_alert_rings_only_its_own_stores_pages_and_the_page_then_reads_it()
    {
        var (app, client) = await StartAsync();
        await ListenerPidAsync();
        var cookieB = await SignInAsync(client, "STORE-002", KeyB);
        var pageA = await ConnectAsync(app, await SignInAsync(client, "STORE-001", KeyA));
        var pageB = await ConnectAsync(app, cookieB);
        var rules = new AlertRules(_db.Ingest, new RuleOptions { CoolerMinutes = 45 });

        await StoreFileNotReadAsync("STORE-002"); // its event rings the events panel (the coolers read events)
        Assert.Equal(1, await rules.RaiseAsync(null, Ct)); // as the consumer does, logged in as ingest

        Assert.Equal(Changes.Events, await NextAsync(pageB));
        Assert.Equal(Changes.Alerts, await NextAsync(pageB));
        using (var read = await GetAsync(client, "/api/stores/STORE-002/alerts", cookieB))
        {
            var alert = (await read.Content.ReadFromJsonAsync<JsonElement>(Ct)).EnumerateArray().Single();
            Assert.Equal(AlertRules.FileNotRead, alert.GetProperty("rule").GetString());
        }
        await QuietAsync(pageA);

        await StoreFileNotReadAsync("STORE-001");
        Assert.Equal(1, await rules.RaiseAsync(null, Ct));
        Assert.Equal(Changes.Events, await NextAsync(pageA));
        Assert.Equal(Changes.Alerts, await NextAsync(pageA));
        await QuietAsync(pageB);
    }

    [Fact]
    public async Task A_flood_of_notices_from_any_login_rings_a_store_at_most_once_a_second_and_text_that_is_not_one_rings_nobody()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow); // SignalR checks a session's end on the real clock
        var (app, client) = await StartAsync(clock);
        await ListenerPidAsync();
        var pageA = await ConnectAsync(app, await SignInAsync(client, "STORE-001", KeyA));
        var pageB = await ConnectAsync(app, await SignInAsync(client, "STORE-002", KeyB));

        // PostgreSQL has no privilege for NOTIFY: here the reader sends them, 50 for store A, then
        // text no service sends, some of it naming store B.
        string[] notThese = ["junk", "alerts", "STORE-002", "cooler STORE-002", "Alerts STORE-002", "alerts STORE\u0007002"];
        await NotifyAsync([.. Enumerable.Repeat("alerts STORE-001", 50), .. notThese]);

        Assert.Equal(Changes.Alerts, await NextAsync(pageA)); // the first rings at once
        await QuietAsync(pageA);                               // the rest wait for the next second
        clock.Advance(ChangeListener.PushEvery);
        Assert.Equal(Changes.Alerts, await NextAsync(pageA)); // and ring once, together
        clock.Advance(ChangeListener.PushEvery);
        await QuietAsync(pageA);
        await QuietAsync(pageB);
    }

    [Fact]
    public async Task After_losing_its_connection_the_listener_reconnects_and_rings_every_page_with_no_notice_sent()
    {
        var (app, client) = await StartAsync();
        var first = await ListenerPidAsync();
        var page = await ConnectAsync(app, await SignInAsync(client, "STORE-001", KeyA));

        await using (var kill = _db.Admin.CreateCommand("SELECT pg_terminate_backend($1)"))
        {
            kill.Parameters.Add(new NpgsqlParameter { Value = first });
            Assert.Equal(true, await kill.ExecuteScalarAsync(Ct));
        }

        // Notices sent while it was away are gone, so every page re-reads every panel.
        Assert.Equal(Changes.Panels, [await NextAsync(page), await NextAsync(page)]);
        Assert.NotEqual(first, await ListenerPidAsync());
        await NotifyAsync(["alerts STORE-001"]);
        Assert.Equal(Changes.Alerts, await NextAsync(page));
    }

    [Fact]
    public async Task The_listener_never_sits_in_a_transaction_so_it_never_holds_back_the_notice_queue()
    {
        await StartAsync();
        var pid = await ListenerPidAsync();

        for (var i = 0; i < 10; i++)
        {
            await using var look = _db.Admin.CreateCommand("SELECT state, xact_start IS NULL, pg_notification_queue_usage() FROM pg_stat_activity WHERE pid = $1");
            look.Parameters.Add(new NpgsqlParameter { Value = pid });
            await using var row = await look.ExecuteReaderAsync(Ct);
            Assert.True(await row.ReadAsync(Ct));
            Assert.Equal(("idle", true, 0.0), (row.GetString(0), row.GetBoolean(1), row.GetDouble(2)));
            await Task.Delay(100, Ct);
        }
    }

    [Fact]
    public async Task The_hub_needs_a_session_and_a_same_site_origin_and_offers_only_websockets()
    {
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        using (var anonymous = await NegotiateAsync(client, null, SameSite))
        {
            Assert.Equal(HttpStatusCode.Unauthorized, anonymous.StatusCode);
        }
        foreach (var origin in new[] { "https://evil.example", "http://localhost.evil.example", "null" })
        {
            using var foreign = await NegotiateAsync(client, cookie, origin);
            Assert.Equal(HttpStatusCode.Forbidden, foreign.StatusCode);
            using var signIn = new HttpRequestMessage(HttpMethod.Post, "/api/session") { Content = JsonContent.Create(new { store = "STORE-001", key = KeyA }) };
            signIn.Headers.Add("Origin", origin);
            using var refused = await client.SendAsync(signIn, Ct);
            Assert.Equal(HttpStatusCode.Forbidden, refused.StatusCode);
            Assert.False(refused.Headers.Contains("Set-Cookie"));
        }

        using var ours = await NegotiateAsync(client, cookie, SameSite);
        Assert.Equal(HttpStatusCode.OK, ours.StatusCode);
        var transports = (await ours.Content.ReadFromJsonAsync<JsonElement>(Ct)).GetProperty("availableTransports").EnumerateArray()
            .Select(t => t.GetProperty("transport").GetString());
        Assert.Equal(["WebSockets"], transports);
    }

    [Fact]
    public async Task The_hub_shares_the_apis_limit_so_the_121st_request_in_a_minute_gets_429()
    {
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        for (var i = 0; i < 60; i++)
        {
            using var read = await GetAsync(client, "/api/stores/STORE-001/alerts", cookie);
            Assert.Equal(HttpStatusCode.OK, read.StatusCode);
            using var negotiate = await NegotiateAsync(client, cookie, SameSite);
            Assert.Equal(HttpStatusCode.OK, negotiate.StatusCode);
        }
        using var over = await NegotiateAsync(client, cookie, SameSite);

        Assert.Equal(HttpStatusCode.TooManyRequests, over.StatusCode);
    }

    [Fact]
    public async Task The_hub_has_no_method_a_page_can_call()
    {
        var callable = typeof(StoreHub).GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetBaseDefinition().DeclaringType == typeof(StoreHub));
        Assert.Empty(callable);

        var (app, client) = await StartAsync();
        var page = await ConnectAsync(app, await SignInAsync(client, "STORE-001", KeyA));
        await Assert.ThrowsAsync<HubException>(() => page.Hub.InvokeAsync("JoinGroup", "store:STORE-002", Ct));
    }

    [Fact]
    public async Task A_pages_live_connection_closes_when_its_session_ends()
    {
        // Signed in 8 hours less 3 seconds ago on the cookie's clock: the session ends 3 s from now on
        // the real clock, the one SignalR checks.
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(8) + TimeSpan.FromSeconds(3));
        var (app, client) = await StartAsync(clock);
        var page = await ConnectAsync(app, await SignInAsync(client, "STORE-001", KeyA));
        var closed = new TaskCompletionSource();
        page.Hub.Closed += _ =>
        {
            closed.TrySetResult();
            return Task.CompletedTask;
        };

        await closed.Task.WaitAsync(TimeSpan.FromSeconds(15), Ct);
        Assert.Equal(HubConnectionState.Disconnected, page.Hub.State);
    }

    private sealed record Page(HubConnection Hub, Channel<string> Rings);

    /// <summary>A page on the dashboard's own site, connected over a WebSocket with its session cookie.</summary>
    private async Task<Page> ConnectAsync(WebApplication app, string cookie)
    {
        var server = app.GetTestServer();
        var rings = Channel.CreateUnbounded<string>();
        var hub = new HubConnectionBuilder()
            .WithUrl(new Uri(server.BaseAddress, DashboardApp.HubPath), o =>
            {
                o.Transports = HttpTransportType.WebSockets;
                o.Headers["Cookie"] = cookie;
                o.Headers["Origin"] = SameSite;
                o.HttpMessageHandlerFactory = _ => server.CreateHandler();
                o.WebSocketFactory = async (context, ct) =>
                {
                    var socket = server.CreateWebSocketClient();
                    socket.ConfigureRequest = r =>
                    {
                        r.Headers.Cookie = cookie;
                        r.Headers.Origin = SameSite;
                    };
                    return await socket.ConnectAsync(context.Uri, ct);
                };
            })
            .Build();
        hub.On<string>(StoreHub.Changed, panel => rings.Writer.TryWrite(panel));
        _hubs.Add(hub);
        await hub.StartAsync(Ct);
        return new Page(hub, rings);
    }

    private static async Task<string> NextAsync(Page page) => await page.Rings.Reader.ReadAsync(Ct).AsTask().WaitAsync(Heard, Ct);

    private static async Task QuietAsync(Page page)
    {
        await Task.Delay(Quiet, Ct);
        Assert.False(page.Rings.Reader.TryRead(out var ring), $"rang with {ring}");
    }

    private static async Task<HttpResponseMessage> NegotiateAsync(HttpClient client, string? cookie, string origin)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, $"{DashboardApp.HubPath}/negotiate?negotiateVersion=1");
        if (cookie is not null)
        {
            request.Headers.Add("Cookie", cookie);
        }
        request.Headers.Add("Origin", origin);
        return await client.SendAsync(request, Ct);
    }

    /// <summary>
    /// The listener's process ID once it is listening and idle, and not <paramref name="not"/>. Idle
    /// alone is not enough: a connection is idle for a moment after it opens, before its LISTEN (CI
    /// caught that: the next sample found the LISTEN running). So its last statement must be the
    /// LISTEN, or the queue check that follows it.
    /// </summary>
    private async Task<int> ListenerPidAsync(int? not = null)
    {
        var until = DateTime.UtcNow + Heard;
        while (true)
        {
            await using var look = _db.Admin.CreateCommand("""
                SELECT pid FROM pg_stat_activity
                WHERE datname = current_database() AND application_name = $1 AND state = 'idle' AND pid IS DISTINCT FROM $2
                  AND query IN ($3, 'SELECT pg_notification_queue_usage()')
                """);
            look.Parameters.Add(new NpgsqlParameter { Value = ChangeListener.ApplicationName });
            look.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = (object?)not ?? DBNull.Value });
            look.Parameters.Add(new NpgsqlParameter { Value = $"LISTEN {Changes.Channel}" });
            if (await look.ExecuteScalarAsync(Ct) is int pid)
            {
                return pid;
            }
            Assert.True(DateTime.UtcNow < until, "the dashboard is not listening");
            await Task.Delay(50, Ct);
        }
    }

    /// <summary>Each notice in its own transaction, sent as the reader: any login can.</summary>
    private async Task NotifyAsync(IEnumerable<string> payloads)
    {
        await using var connection = await _db.Reader.OpenConnectionAsync(Ct);
        foreach (var payload in payloads)
        {
            await using var notify = new NpgsqlCommand("SELECT pg_notify($1, $2)", connection);
            notify.Parameters.Add(new NpgsqlParameter { Value = Changes.Channel });
            notify.Parameters.Add(new NpgsqlParameter { Value = payload });
            await notify.ExecuteNonQueryAsync(Ct);
        }
    }

    /// <summary>A till file the edge agent received and could not read: the file_not_read rule raises an alert for it.</summary>
    private async Task StoreFileNotReadAsync(string store)
    {
        var offset = _offset++;
        var file = $"pos_{store}_20261123_{offset:0000}.csv";
        var payload = $$"""{"StoreId":"{{store}}","Source":"{{file}}","Outcome":"Rejected","Lines":0,"Quarantined":0,"SizeBytes":900,"LastWriteUtc":"2026-11-23T12:00:00+00:00"}""";
        var message = Messages.Raw(store, OutboxSender.Envelope(
            new OutboxEvent(offset + 1, $"file-{store}-{offset}", "POS", Outbox.FileReceivedType, file, payload, Messages.StoredAt), store), offset);
        Assert.Equal(1, (await new EventStore(_db.Ingest).StoreAsync([message], Ct)).Stored);
    }
}
