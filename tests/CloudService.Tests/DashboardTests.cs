using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using CloudService.Dashboard;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CloudService.Tests;

/// <summary>
/// The dashboard's server (ADR 016), in memory with its shipped appsettings.json, against a real
/// PostgreSQL holding two stores. A session reads its own store and nothing of the other's, through
/// every store URL there is; the cookie, the limits and the startup checks are the ones that ship.
/// </summary>
public sealed partial class DashboardTests(PostgresFixture postgres) : IAsyncLifetime
{
    private const string KeyA = "store-one-key-for-tests-only";
    private const string KeyB = "store-two-key-for-tests-only";
    private static readonly DateTimeOffset Noon = new(2026, 11, 23, 12, 0, 0, TimeSpan.Zero);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly List<WebApplication> _apps = [];
    private readonly string _keys = Path.Combine(Path.GetTempPath(), "storebridge-dashboard-tests", Guid.NewGuid().ToString("N"));
    private TestDatabase _db = null!;

    public async ValueTask InitializeAsync() => _db = await postgres.DatabaseAsync();

    public async ValueTask DisposeAsync()
    {
        foreach (var hub in _hubs) // DashboardTests.Live.cs: closed before their servers stop
        {
            await hub.DisposeAsync();
        }
        foreach (var app in _apps)
        {
            await app.StopAsync(CancellationToken.None); // as a real shutdown: live connections close first
            await app.DisposeAsync();
        }
        await _db.DisposeAsync();
        if (Directory.Exists(_keys))
        {
            Directory.Delete(_keys, recursive: true);
        }
    }

    [Fact]
    public async Task A_session_reads_its_own_stores_alerts_newest_first_and_none_of_another_stores()
    {
        await AddAlertAsync("STORE-001", "COOLER-01", Noon);
        await AddAlertAsync("STORE-001", "pos-export", Noon.AddMinutes(1), rule: "missing_export", severity: "warning");
        await AddAlertAsync("STORE-002", "COOLER-09", Noon.AddMinutes(2));
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        using var response = await GetAsync(client, "/api/stores/STORE-001/alerts", cookie);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var alerts = (await response.Content.ReadFromJsonAsync<JsonElement>(Ct)).EnumerateArray().ToList();
        Assert.Equal(["pos-export", "COOLER-01"], alerts.Select(a => a.GetProperty("assetId").GetString()));
        Assert.Equal(["missing_export", "cooler_warm"], alerts.Select(a => a.GetProperty("rule").GetString()));
        Assert.Equal("warning", alerts[0].GetProperty("severity").GetString());
        Assert.Equal(Noon.AddMinutes(45), alerts[1].GetProperty("raisedAt").GetDateTimeOffset());
        Assert.Equal(5.0m, alerts[1].GetProperty("detail").GetProperty("limit_c").GetDecimal());
    }

    [Fact]
    public async Task Another_stores_address_answers_404_with_none_of_its_data_as_a_store_that_does_not_exist()
    {
        await AddAlertAsync("STORE-001", "COOLER-01", Noon);
        await AddAlertAsync("STORE-002", "COOLER-09", Noon);
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        foreach (var other in new[] { "STORE-002", "STORE-999", "store-001" })
        {
            using var response = await GetAsync(client, $"/api/stores/{other}/alerts", cookie);
            Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
            var body = await response.Content.ReadAsStringAsync(Ct);
            Assert.DoesNotContain("COOLER", body, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Every_store_url_refuses_another_stores_session_with_404_and_no_session_with_401()
    {
        await AddAlertAsync("STORE-002", "COOLER-09", Noon);
        var (app, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);
        // Every endpoint under the store prefix, so one added in a later slice is checked too.
        var storeUrls = ((IEndpointRouteBuilder)app).DataSources.SelectMany(d => d.Endpoints).OfType<RouteEndpoint>()
            .Where(e => e.RoutePattern.RawText!.StartsWith(DashboardApp.StoreRoutes + "/", StringComparison.Ordinal))
            .SelectMany(e => e.Metadata.GetMetadata<HttpMethodMetadata>()!.HttpMethods.Select(m => (Method: m, Path: e.RoutePattern.RawText!)))
            .ToList();
        Assert.NotEmpty(storeUrls);

        foreach (var (method, path) in storeUrls)
        {
            using var asB = await SendAsync(client, new HttpMethod(method), path.Replace("{storeId}", "STORE-002", StringComparison.Ordinal), cookie);
            Assert.Equal(HttpStatusCode.NotFound, asB.StatusCode);
            using var anonymous = await SendAsync(client, new HttpMethod(method), path.Replace("{storeId}", "STORE-001", StringComparison.Ordinal), null);
            Assert.Equal(HttpStatusCode.Unauthorized, anonymous.StatusCode); // not a redirect to a sign-in page
        }
    }

    [Fact]
    public async Task A_wrong_key_an_unknown_store_and_another_stores_key_are_refused_alike_and_the_right_key_opens_a_session()
    {
        var (_, client) = await StartAsync();

        foreach (var (store, key) in new[] { ("STORE-001", "a-wrong-key-of-some-length"), ("STORE-999", KeyA), ("STORE-001", KeyB), (null, null) })
        {
            using var refused = await client.PostAsJsonAsync("/api/session", new { store, key }, Ct);
            Assert.Equal(HttpStatusCode.Unauthorized, refused.StatusCode);
            Assert.False(refused.Headers.Contains("Set-Cookie"));
        }
        using (var none = await GetAsync(client, "/api/session", null))
        {
            Assert.Equal(HttpStatusCode.Unauthorized, none.StatusCode);
        }

        var cookie = await SignInAsync(client, "STORE-001", KeyA);
        using var session = await GetAsync(client, "/api/session", cookie);
        Assert.Equal("STORE-001", (await session.Content.ReadFromJsonAsync<JsonElement>(Ct)).GetProperty("store").GetString());
    }

    [Fact]
    public async Task The_sixth_sign_in_try_in_a_minute_gets_429_even_with_the_right_key()
    {
        var (app, client) = await StartAsync();
        var tries = app.Services.GetRequiredService<IOptions<DashboardOptions>>().Value.SignInTriesPerMinute;
        Assert.Equal(5, tries); // ADR 016's assumption, as shipped in appsettings.json

        for (var i = 0; i < tries; i++)
        {
            using var wrong = await client.PostAsJsonAsync("/api/session", new { store = "STORE-001", key = $"guess-number-{i:00}-of-many" }, Ct);
            Assert.Equal(HttpStatusCode.Unauthorized, wrong.StatusCode);
        }
        using var right = await client.PostAsJsonAsync("/api/session", new { store = "STORE-001", key = KeyA }, Ct);
        Assert.Equal(HttpStatusCode.TooManyRequests, right.StatusCode);
        Assert.False(right.Headers.Contains("Set-Cookie"));
    }

    [Fact]
    public async Task Api_requests_beyond_the_limit_get_429()
    {
        var (app, client) = await StartAsync();
        var limit = app.Services.GetRequiredService<IOptions<DashboardOptions>>().Value.RequestsPerMinute;
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        for (var i = 0; i < limit; i++)
        {
            using var ok = await GetAsync(client, "/api/session", cookie);
            Assert.Equal(HttpStatusCode.OK, ok.StatusCode);
        }
        using var over = await GetAsync(client, "/api/stores/STORE-001/alerts", cookie);
        Assert.Equal(HttpStatusCode.TooManyRequests, over.StatusCode);
    }

    [Fact]
    public async Task The_cookie_is_hidden_from_scripts_kept_from_other_sites_and_needs_TLS_unless_the_local_demo_says_otherwise()
    {
        var (_, client) = await StartAsync();
        var shipped = SetCookie(await client.PostAsJsonAsync("/api/session", new { store = "STORE-001", key = KeyA }, Ct));
        Assert.StartsWith("__Host-storebridge-session=", shipped, StringComparison.Ordinal);
        Assert.Contains("; httponly", shipped, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("; samesite=strict", shipped, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("; secure", shipped, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("; path=/", shipped, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("domain=", shipped, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("expires=", shipped, StringComparison.OrdinalIgnoreCase); // gone when the browser closes

        var (_, local) = await StartAsync(("CloudService:Dashboard:AllowInsecureHttp", "true"));
        var demo = SetCookie(await local.PostAsJsonAsync("/api/session", new { store = "STORE-001", key = KeyA }, Ct));
        Assert.StartsWith("storebridge-session=", demo, StringComparison.Ordinal);
        Assert.DoesNotContain("; secure", demo, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("; httponly", demo, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("; samesite=strict", demo, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_sign_in_must_be_json_so_another_sites_form_cannot_send_one()
    {
        var (_, client) = await StartAsync();
        using var form = new FormUrlEncodedContent([new("store", "STORE-001"), new("key", KeyA)]);

        using var response = await client.PostAsync("/api/session", form, Ct);

        Assert.Equal(HttpStatusCode.UnsupportedMediaType, response.StatusCode);
        Assert.False(response.Headers.Contains("Set-Cookie"));
    }

    [Fact]
    public async Task No_other_origin_is_told_it_may_read_the_api()
    {
        await AddAlertAsync("STORE-001", "COOLER-01", Noon);
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        using var read = new HttpRequestMessage(HttpMethod.Get, "/api/stores/STORE-001/alerts");
        read.Headers.Add("Cookie", cookie);
        read.Headers.Add("Origin", "https://evil.example");
        using var preflight = new HttpRequestMessage(HttpMethod.Options, "/api/stores/STORE-001/alerts");
        preflight.Headers.Add("Origin", "https://evil.example");
        preflight.Headers.Add("Access-Control-Request-Method", "GET");

        foreach (var request in new[] { read, preflight })
        {
            using var response = await client.SendAsync(request, Ct);
            Assert.DoesNotContain(response.Headers, h => h.Key.StartsWith("Access-Control-", StringComparison.OrdinalIgnoreCase));
        }
    }

    [Fact]
    public async Task An_alerts_text_comes_back_as_json_data_never_markup_and_is_not_cached()
    {
        const string Hostile = "<img src=x onerror=alert(1)>";
        await AddAlertAsync("STORE-001", "COOLER-01", Noon, JsonSerializer.Serialize(new { file = Hostile }));
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        using var response = await GetAsync(client, "/api/stores/STORE-001/alerts", cookie);

        Assert.Equal("application/json", response.Content.Headers.ContentType?.MediaType);
        Assert.Equal("nosniff", response.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal("no-store", response.Headers.CacheControl?.ToString());
        // The text arrives as it was stored: the detail is PostgreSQL's JSON, written out as it came,
        // so `<` is not escaped here. JSON served as JSON with nosniff never runs, and the page shows
        // it as text (React).
        var body = await response.Content.ReadAsStringAsync(Ct);
        Assert.Equal(Hostile, JsonDocument.Parse(body).RootElement[0].GetProperty("detail").GetProperty("file").GetString());
    }

    [Fact]
    public async Task A_restarted_server_still_accepts_a_cookie_and_keeps_its_keys_in_the_folder_set()
    {
        var (first, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);
        await first.StopAsync(Ct);
        Assert.NotEmpty(Directory.GetFiles(_keys, "key-*.xml"));

        var (_, restarted) = await StartAsync();
        using var session = await GetAsync(restarted, "/api/session", cookie);

        Assert.Equal(HttpStatusCode.OK, session.StatusCode);
    }

    [Fact]
    public async Task Serve_refuses_to_start_without_a_keys_folder()
    {
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => BuildAsync(null, ("CloudService:Dashboard:KeysFolder", null)));
        Assert.Contains("KeysFolder", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task At_most_200_come_back_newest_stored_first_so_one_that_arrives_late_after_an_outage_is_among_them()
    {
        // 201 alerts stored a second apart, then one from yesterday's readings, stored last (the
        // agent was offline and its outbox drained).
        await using (var many = _db.Ingest.CreateCommand("""
            INSERT INTO alerts (store_id, rule, asset_id, evidence_from, raised_at, severity, detail, created_at)
            SELECT 'STORE-001', 'cooler_warm', 'COOLER-' || lpad(i::text, 3, '0'), $1, $1 + i * interval '1 minute', 'critical', '{}'::jsonb,
                   $1 + i * interval '1 second'
            FROM generate_series(0, 200) AS i
            UNION ALL
            SELECT 'STORE-001', 'cooler_warm', 'LATE', $1 - interval '1 day', $1 - interval '1 day', 'critical', '{}'::jsonb, $1 + interval '1 hour'
            """))
        {
            many.Parameters.Add(new NpgsqlParameter { Value = Noon });
            await many.ExecuteNonQueryAsync(Ct);
        }
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        using var response = await GetAsync(client, "/api/stores/STORE-001/alerts", cookie);

        var assets = (await response.Content.ReadFromJsonAsync<JsonElement>(Ct)).EnumerateArray().Select(a => a.GetProperty("assetId").GetString()).ToList();
        Assert.Equal(StoreReader.AlertLimit, assets.Count);
        Assert.Equal(["LATE", "COOLER-200"], assets[..2]);
        Assert.Equal("COOLER-002", assets[^1]);
    }

    [Fact]
    public async Task A_session_ends_after_one_shift_however_much_it_is_used()
    {
        var clock = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(Noon);
        var (_, client) = await StartAsync(clock);
        var cookie = await SignInAsync(client, "STORE-001", KeyA);

        foreach (var (after, expected) in new[] { (TimeSpan.FromHours(4), HttpStatusCode.OK), (TimeSpan.FromHours(7.9), HttpStatusCode.OK),
                                                  (TimeSpan.FromHours(8.1), HttpStatusCode.Unauthorized) })
        {
            clock.SetUtcNow(Noon + after);
            using var response = await GetAsync(client, "/api/session", cookie);
            Assert.Equal(expected, response.StatusCode);
            if (response.Headers.TryGetValues("Set-Cookie", out var renewed))
            {
                cookie = renewed.Single().Split(';')[0]; // as a browser would: a renewed cookie replaces the old one
            }
        }
    }

    [Fact]
    public async Task Signing_out_tells_the_browser_to_delete_the_cookie()
    {
        var (_, client) = await StartAsync();
        var cookie = await SignInAsync(client, "STORE-001", KeyA);
        using var signOut = new HttpRequestMessage(HttpMethod.Delete, "/api/session");
        signOut.Headers.Add("Cookie", cookie);

        using var response = await client.SendAsync(signOut, Ct);

        Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);
        var deleted = response.Headers.GetValues("Set-Cookie").Single();
        Assert.StartsWith("__Host-storebridge-session=;", deleted, StringComparison.Ordinal);
        Assert.Contains("expires=Thu, 01 Jan 1970", deleted, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Serve_refuses_to_start_logged_in_as_the_ingest_role()
    {
        var e = await Assert.ThrowsAsync<InvalidOperationException>(() => BuildAsync(_db.IngestConnection));
        Assert.Contains("storebridge_reader", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Serve_refuses_to_start_with_no_store_keys_or_a_short_one()
    {
        await Assert.ThrowsAsync<OptionsValidationException>(() => BuildAsync(null,
            ("CloudService:Dashboard:StoreKeys:STORE-001", null), ("CloudService:Dashboard:StoreKeys:STORE-002", null)));
        await Assert.ThrowsAsync<OptionsValidationException>(() => BuildAsync(null, ("CloudService:Dashboard:StoreKeys:STORE-002", "too-short")));
    }

    /// <summary>The server as shipped, with this test's database and two stores' keys; a null value leaves a setting out.</summary>
    private Task<WebApplication> BuildAsync(string? login = null, params (string Key, string? Value)[] settings) => BuildAsync(login, null, settings);

    private async Task<WebApplication> BuildAsync(string? login, TimeProvider? clock, params (string Key, string? Value)[] settings)
    {
        var config = new Dictionary<string, string?>
        {
            [$"ConnectionStrings:{DashboardApp.ReaderConnection}"] = login ?? _db.ReaderConnection,
            ["CloudService:Dashboard:StoreKeys:STORE-001"] = KeyA,
            ["CloudService:Dashboard:StoreKeys:STORE-002"] = KeyB,
            ["CloudService:Dashboard:KeysFolder"] = _keys,
        };
        foreach (var (key, value) in settings)
        {
            if (value is null) config.Remove(key);
            else config[key] = value;
        }
        var app = await DashboardApp.BuildAsync([], ContentRoot(), b =>
        {
            b.WebHost.UseTestServer();
            b.Configuration.AddInMemoryCollection(config);
            if (clock is not null)
            {
                b.Services.AddSingleton(clock); // the cookie's clock: ASP.NET Core takes TimeProvider from the services
            }
        }, Ct);
        _apps.Add(app);
        return app;
    }

    private Task<(WebApplication App, HttpClient Client)> StartAsync(params (string Key, string? Value)[] settings) => StartAsync(null, settings);

    private async Task<(WebApplication App, HttpClient Client)> StartAsync(TimeProvider? clock, params (string Key, string? Value)[] settings)
    {
        var app = await BuildAsync(null, clock, settings);
        await app.StartAsync(Ct);
        return (app, app.GetTestClient());
    }

    /// <summary>The source folder, so the tests read the appsettings.json that ships, not a copy in the test output.</summary>
    private static string ContentRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "StoreBridge.slnx"))) dir = dir.Parent;
        return Path.Combine(dir?.FullName ?? throw new InvalidOperationException("StoreBridge.slnx not found above the test binaries"), "src", "CloudService");
    }

    private async Task AddAlertAsync(string store, string asset, DateTimeOffset createdAt, string detail = """{"limit_c": 5.0}""",
        string rule = "cooler_warm", string severity = "critical")
    {
        await using var command = _db.Ingest.CreateCommand("""
            INSERT INTO alerts (store_id, rule, asset_id, evidence_from, raised_at, severity, detail, created_at)
            VALUES ($1, $2, $3, $4, $4 + interval '45 minutes', $5, $6::jsonb, $7)
            """);
        foreach (var value in new object[] { store, rule, asset, Noon, severity, detail, createdAt })
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }
        await command.ExecuteNonQueryAsync(Ct);
    }

    private static async Task<string> SignInAsync(HttpClient client, string store, string key)
    {
        using var response = await client.PostAsJsonAsync("/api/session", new { store, key }, Ct);
        Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);
        return SetCookie(response).Split(';')[0];
    }

    private static string SetCookie(HttpResponseMessage response)
    {
        using (response)
        {
            return response.Headers.GetValues("Set-Cookie").Single();
        }
    }

    private static Task<HttpResponseMessage> GetAsync(HttpClient client, string path, string? cookie) => SendAsync(client, HttpMethod.Get, path, cookie);

    private static async Task<HttpResponseMessage> SendAsync(HttpClient client, HttpMethod method, string path, string? cookie)
    {
        using var request = new HttpRequestMessage(method, path);
        if (cookie is not null)
        {
            request.Headers.Add("Cookie", cookie);
        }
        return await client.SendAsync(request, Ct);
    }
}
