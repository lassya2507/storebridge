using System.ComponentModel.DataAnnotations;
using System.Net.Http.Headers;
using EdgeAgent.Storage;
using Microsoft.Extensions.Options;
using Polly.Telemetry;

namespace EdgeAgent.Scheduling;

/// <summary>Settings for the scheduling API connector, section <c>EdgeAgent:Scheduling</c>.</summary>
public sealed class SchedulingApiOptions
{
    public const string SectionName = "EdgeAgent:Scheduling";

    /// <summary>Off unless set: a store without the API needs no settings for it.</summary>
    public bool Enabled { get; set; }

    [Required]
    public Uri? BaseUrl { get; set; }

    [Required]
    public string ClientId { get; set; } = "";

    /// <summary>From the environment or a secret store; never in appsettings.json or git.</summary>
    [Required, MinLength(16)]
    public string ClientSecret { get; set; } = "";

    /// <summary>Allows http:// for the simulator on a private Docker network. Never set in a store.</summary>
    public bool AllowInsecureHttp { get; set; }

    [Range(1, 86400)]
    public int PollEverySeconds { get; set; } = 300;

    [Range(0, 86400)]
    public int LookbackSeconds { get; set; } = 300;

    [Range(1, 100)]
    public int PageSize { get; set; } = 100;

    [Range(1, 10_000)]
    public int MaxPagesPerPoll { get; set; } = 50;

    [Range(1024, 16_777_216)]
    public int MaxResponseBytes { get; set; } = 1_048_576;
}

public static class SchedulingSetup
{
    public const string ApiClient = "Scheduling.Api";
    public const string TokenClient = "Scheduling.Token";

    public static void AddSchedulingApi(IServiceCollection services, IConfiguration configuration)
    {
        var section = configuration.GetSection(SchedulingApiOptions.SectionName);
        if (!section.GetValue("Enabled", false))
        {
            return;
        }

        services.AddOptions<SchedulingApiOptions>()
            .Bind(section)
            .ValidateDataAnnotations()
            .Validate(IsSafeBaseUrl, $"{SchedulingApiOptions.SectionName}: BaseUrl must be an absolute https:// URL "
                + "with no user name or password in it (http:// only with AllowInsecureHttp, for the simulator)")
            .ValidateOnStart();

        // Both clients get Microsoft's standard resilience pipeline: retries with exponential
        // backoff and jitter on 5xx, 408 and 429 (honouring Retry-After), a per-attempt and a total
        // timeout, and a circuit breaker. `Resilience` in the section can tune it. Redirects are not
        // followed: the token must never be sent on to wherever a 3xx points.
        var resilience = section.GetSection("Resilience");
        // The overload that reads settings throws on a missing section, so the defaults need their own call.
        void AddResilience(IHttpClientBuilder client)
        {
            if (resilience.Exists()) client.AddStandardResilienceHandler(resilience);
            else client.AddStandardResilienceHandler();
        }
        // Polly logs every timeout as an error, though a timed-out attempt is retried and a poll that
        // fails in the end is logged once, as an error, by the Worker: one outage showed as four
        // errors in the real run. Timeouts become warnings; every other event keeps its severity.
        services.Configure<TelemetryOptions>(o => o.SeverityProvider = TimeoutsAreWarnings);

        var token = services.AddHttpClient(TokenClient, Configure);
        token.ConfigurePrimaryHttpMessageHandler(NoRedirects);
        AddResilience(token);

        var api = services.AddHttpClient(ApiClient, Configure);
        api.ConfigurePrimaryHttpMessageHandler(NoRedirects);
        AddResilience(api);                              // outer: wraps every attempt
        api.AddHttpMessageHandler<BearerTokenHandler>(); // inner: a fresh token per attempt

        services.AddSingleton(sp => new SchedulingTokens(
            () => Factory(sp).CreateClient(TokenClient), Options(sp), sp.GetRequiredService<TimeProvider>()));
        services.AddTransient<BearerTokenHandler>();
        services.AddSingleton<IConnector>(sp => new SchedulingConnector(
            () => Factory(sp).CreateClient(ApiClient),
            new OutboxSyncStore<Shift>(sp.GetRequiredService<Outbox>(), SchedulingConnector.ConnectorName), Options(sp),
            Agent(sp).StoreId, sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILoggerFactory>().CreateLogger("EdgeAgent.Scheduling")));
    }

    private static ResilienceEventSeverity TimeoutsAreWarnings(SeverityProviderArguments args) =>
        args.Event.EventName == "OnTimeout" ? ResilienceEventSeverity.Warning : args.Event.Severity;

    private static bool IsSafeBaseUrl(SchedulingApiOptions o) =>
        o.BaseUrl is { IsAbsoluteUri: true, UserInfo.Length: 0 } url
        && (url.Scheme == Uri.UriSchemeHttps || (o.AllowInsecureHttp && url.Scheme == Uri.UriSchemeHttp));

    private static void Configure(IServiceProvider sp, HttpClient client)
    {
        var o = Options(sp);
        var root = o.BaseUrl!.AbsoluteUri;
        // A trailing slash, so relative paths are added to the base path rather than replacing its last part.
        client.BaseAddress = new Uri(root.EndsWith('/') ? root : root + "/");
        client.MaxResponseContentBufferSize = o.MaxResponseBytes;
        client.DefaultRequestHeaders.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
    }

    private static HttpMessageHandler NoRedirects() => new SocketsHttpHandler { AllowAutoRedirect = false };

    private static IHttpClientFactory Factory(IServiceProvider sp) => sp.GetRequiredService<IHttpClientFactory>();

    private static SchedulingApiOptions Options(IServiceProvider sp) => sp.GetRequiredService<IOptions<SchedulingApiOptions>>().Value;

    private static EdgeAgentOptions Agent(IServiceProvider sp) => sp.GetRequiredService<IOptions<EdgeAgentOptions>>().Value;
}
