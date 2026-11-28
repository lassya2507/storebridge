using System.Diagnostics;
using System.Net;
using EdgeAgent.FileDrop;
using EdgeAgent.Scheduling;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly.Timeout;

namespace EdgeAgent.Tests;

/// <summary>
/// The connector as the agent builds it: settings checks, and the real HTTP pipeline (Microsoft's
/// resilience handler, then the token handler) in front of a scripted server.
/// </summary>
public sealed class SchedulingSetupTests : IDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-setup-");
    private readonly ListLoggerProvider _logs = new();

    public void Dispose() => _state.Delete(recursive: true);

    /// <param name="overrides">Settings under EdgeAgent:Scheduling; a null value removes the setting.</param>
    private ServiceProvider Build(HttpMessageHandler? server, params (string Key, string? Value)[] overrides)
    {
        var settings = new Dictionary<string, string?>
        {
            ["EdgeAgent:StoreId"] = "STORE-001",
            ["EdgeAgent:StoreTimeZone"] = "Europe/London",
            ["EdgeAgent:StateFolder"] = _state.FullName,
            ["EdgeAgent:PosDrop:Enabled"] = "false",
            ["EdgeAgent:CoolerDrop:Enabled"] = "false",
            ["EdgeAgent:Scheduling:Enabled"] = "true",
            ["EdgeAgent:Scheduling:BaseUrl"] = "https://scheduling.test/",
            ["EdgeAgent:Scheduling:ClientId"] = "edge-agent",
            ["EdgeAgent:Scheduling:ClientSecret"] = "a-test-secret-of-32-characters!!",
            // Retries 10 ms apart instead of 2 s, so a wait the test measures can only be Retry-After.
            ["EdgeAgent:Scheduling:Resilience:Retry:Delay"] = "00:00:00.010",
        };
        foreach (var (key, value) in overrides)
        {
            if (value is null) settings.Remove($"EdgeAgent:Scheduling:{key}");
            else settings[$"EdgeAgent:Scheduling:{key}"] = value;
        }

        var services = new ServiceCollection()
            .AddLogging(logging => logging.AddProvider(_logs))
            .AddSingleton(TimeProvider.System)
            .AddEdgeAgent(new ConfigurationBuilder().AddInMemoryCollection(settings).Build());
        if (server is not null)
        {
            // The last primary handler registered wins: the scripted server replaces the network.
            services.AddHttpClient(SchedulingSetup.ApiClient).ConfigurePrimaryHttpMessageHandler(() => server);
            services.AddHttpClient(SchedulingSetup.TokenClient).ConfigurePrimaryHttpMessageHandler(() => server);
        }
        return services.BuildServiceProvider();
    }

    [Fact]
    public void The_connector_is_off_unless_enabled()
    {
        using var services = Build(null, ("Enabled", "false"));

        Assert.DoesNotContain(services.GetServices<IConnector>(), c => c.Name == "Scheduling");
    }

    [Theory]
    [InlineData("BaseUrl", "http://scheduling.test/", "BaseUrl must be an absolute https:// URL")]
    [InlineData("BaseUrl", "https://user:password@scheduling.test/", "no user name or password")]
    [InlineData("ClientSecret", "short", "ClientSecret")]
    [InlineData("ClientId", "", "ClientId")]
    [InlineData("PageSize", "500", "PageSize")]
    public void A_bad_setting_stops_startup_with_a_clear_message(string key, string value, string message)
    {
        using var services = Build(null, (key, value));

        var e = Assert.Throws<OptionsValidationException>(() => services.GetServices<IConnector>().ToList());
        Assert.Contains(message, e.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("a-test-secret", e.Message, StringComparison.Ordinal); // never echo the secret
    }

    /// <summary>
    /// Production has no <c>Resilience</c> section; the other tests add one to shorten the waits.
    /// A run of the real agent found that the settings overload throws without it.
    /// </summary>
    [Fact]
    public void The_connector_builds_with_the_default_retry_settings()
    {
        using var services = Build(null, ("Resilience:Retry:Delay", null)); // no Resilience section at all

        Assert.Contains(services.GetServices<IConnector>(), c => c.Name == "Scheduling");
    }

    [Fact]
    public void Plain_http_is_allowed_only_when_asked_for()
    {
        using var services = Build(null, ("BaseUrl", "http://scheduling-api:8081/"), ("AllowInsecureHttp", "true"));

        Assert.Contains(services.GetServices<IConnector>(), c => c.Name == "Scheduling");
    }

    [Fact]
    public async Task The_pipeline_rides_out_429_503_and_an_expired_token_and_honours_Retry_After()
    {
        var server = new ScriptedServer(
            Answer(HttpStatusCode.TooManyRequests, retryAfterSeconds: 1),
            Answer(HttpStatusCode.ServiceUnavailable),
            Answer(HttpStatusCode.Unauthorized), // the token expired early
            FakeSchedulingApi.Json($$"""{"data":[{{FakeSchedulingApi.Shift(1, "2026-11-23T09:00:00Z")}}],"next_cursor":null}"""));
        await using var services = Build(server);
        var connector = services.GetServices<IConnector>().Single(c => c.Name == "Scheduling");

        var clock = Stopwatch.StartNew();
        await connector.PollAsync(Ct);

        Assert.Equal(4, server.ApiRequests); // 429, 503, 401, then the page
        Assert.Equal(2, services.GetRequiredService<SchedulingTokens>().Requested); // the first token, and one after the 401
        Assert.True(clock.Elapsed >= TimeSpan.FromSeconds(0.9), $"waited {clock.Elapsed.TotalMilliseconds:N0} ms; Retry-After said 1 s");
        Assert.Equal(["Shift"], OutboxDb.Events(_state.FullName).Select(e => e.Type)); // the page's one shift, in the outbox
    }

    /// <summary>The real network handler, as built: a 3xx must not carry the token somewhere else.</summary>
    [Theory]
    [InlineData(SchedulingSetup.ApiClient)]
    [InlineData(SchedulingSetup.TokenClient)]
    public void Redirects_are_not_followed(string client)
    {
        using var services = Build(null);
        var handler = services.GetRequiredService<IHttpMessageHandlerFactory>().CreateHandler(client);
        while (handler is DelegatingHandler outer) handler = outer.InnerHandler!;

        Assert.False(Assert.IsType<SocketsHttpHandler>(handler).AllowAutoRedirect);
    }

    [Fact]
    public async Task An_answer_over_the_size_limit_is_refused()
    {
        var huge = FakeSchedulingApi.Json($$"""{"data":[],"padding":"{{new string('x', 4096)}}","next_cursor":null}""");
        await using var services = Build(new ScriptedServer(huge), ("MaxResponseBytes", "2048"));
        var connector = services.GetServices<IConnector>().Single(c => c.Name == "Scheduling");

        await Assert.ThrowsAsync<HttpRequestException>(() => connector.PollAsync(Ct));
    }

    /// <summary>
    /// A link gone quiet: two attempts time out, then the whole request does, as in the real run.
    /// The Worker logs the failed poll once, as an error; Polly's timeouts must not add more errors.
    /// </summary>
    [Fact]
    public async Task Timeouts_are_warnings_so_one_failed_poll_is_one_error()
    {
        await using var services = Build(new QuietServer(),
            ("Resilience:AttemptTimeout:Timeout", "00:00:00.100"), ("Resilience:TotalRequestTimeout:Timeout", "00:00:00.250"));
        var connector = services.GetServices<IConnector>().Single(c => c.Name == "Scheduling");

        await Assert.ThrowsAsync<TimeoutRejectedException>(() => connector.PollAsync(Ct));

        Assert.Contains(_logs.Entries, e => e.Level == LogLevel.Warning && e.Message.Contains("'OnTimeout'", StringComparison.Ordinal));
        Assert.DoesNotContain(_logs.Entries, e => e.Level >= LogLevel.Error);
    }

    /// <summary>Issues tokens, then never answers a shift request: the network has gone quiet.</summary>
    private sealed class QuietServer : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.RequestUri!.AbsolutePath == "/oauth/token")
            {
                return FakeSchedulingApi.Json("""{"access_token":"token-1","token_type":"Bearer","expires_in":300}""");
            }
            await Task.Delay(Timeout.Infinite, cancellationToken);
            throw new InvalidOperationException("unreachable: the delay only ends by cancellation");
        }
    }

    private static HttpResponseMessage Answer(HttpStatusCode status, int? retryAfterSeconds = null)
    {
        var response = FakeSchedulingApi.Json("""{"error":"scripted"}""", status);
        if (retryAfterSeconds is { } s) response.Headers.RetryAfter = new System.Net.Http.Headers.RetryConditionHeaderValue(TimeSpan.FromSeconds(s));
        return response;
    }

    /// <summary>Issues tokens on /oauth/token, and answers shift requests from a script, in order.</summary>
    private sealed class ScriptedServer(params HttpResponseMessage[] script) : HttpMessageHandler
    {
        private int _tokens;

        public int ApiRequests { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.RequestUri!.AbsolutePath == "/oauth/token")
            {
                return Task.FromResult(FakeSchedulingApi.Json(
                    $$"""{"access_token":"token-{{++_tokens}}","token_type":"Bearer","expires_in":300}"""));
            }
            return Task.FromResult(script[Math.Min(ApiRequests++, script.Length - 1)]);
        }
    }
}
