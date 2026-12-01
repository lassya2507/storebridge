using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Threading.RateLimiting;
using CloudService.Ingest;
using CloudService.Storage;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.StaticFiles;
using Microsoft.Extensions.FileProviders;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CloudService.Dashboard;

/// <summary>The body of <c>POST /api/session</c>: which store, and its key.</summary>
public sealed record SignInRequest(string? Store, string? Key);

/// <summary>What <c>GET /api/session</c> answers: the session's store.</summary>
public sealed record SessionView(string Store);

/// <summary>
/// The dashboard's server, <c>CloudService serve</c> (ADR 016): the API and the live hub; the page joins
/// them. It logs in as <c>storebridge_reader</c> and refuses to run as anything else. Python
/// equivalent: a FastAPI app with a session-cookie dependency on every store route.
/// </summary>
public static class DashboardApp
{
    public const string ReaderConnection = "Reader";
    public const string StoreClaim = "store";

    /// <summary>Every URL that reads a store's data is under this prefix, and so passes the store check.</summary>
    public const string StoreRoutes = "/api/stores/{storeId}";

    /// <summary>
    /// The largest request body Kestrel takes, then 413: a sign-in is about 60 bytes, and the hub's
    /// messages have their own 1 KB cap. Kestrel's default is 30 MB a request.
    /// </summary>
    public const long MaxRequestBodyBytes = 16 * 1024;

    /// <summary>The live hub (<see cref="StoreHub"/>): it carries no data, so it needs no store in its URL.</summary>
    public const string HubPath = "/hub";

    /// <summary>
    /// On every answer: scripts, styles, images and connections (the API, the hub's WebSocket) from this
    /// site only; no plugins, no other site may frame the page, forms post only here. The build has no
    /// inline script, so none is allowed. Python equivalent: a middleware setting the header.
    /// </summary>
    public const string ContentSecurityPolicy =
        "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; " +
        "base-uri 'none'; form-action 'self'; frame-ancestors 'none'";

    private const string SignInLimit = "sign-in";
    private const string ApiLimit = "api";

    // What a key is compared with when the store has none, so a wrong store and a wrong key take the same path.
    private static readonly byte[] NoStoreKey = RandomNumberGenerator.GetBytes(32);

    /// <summary>
    /// The server, checked and ready to run: its settings, then its login (it must be the reader role)
    /// and the schema. Nothing is served before both pass. <paramref name="before"/> lets tests put in a
    /// test server and their database before anything is registered.
    /// </summary>
    /// <param name="contentRoot">Where <c>appsettings.json</c> is: the program's folder, or the source folder in tests.</param>
    public static async Task<WebApplication> BuildAsync(string[] args, string contentRoot, Action<WebApplicationBuilder>? before = null, CancellationToken ct = default)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { Args = args, ContentRootPath = contentRoot });
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Limits.MaxRequestBodySize = MaxRequestBodyBytes); // checked in docker_check
        before?.Invoke(builder);
        AddServices(builder);
        var app = builder.Build();
        try
        {
            var page = app.Services.GetRequiredService<IOptions<DashboardOptions>>().Value.PageFolder;
            if (page.Length > 0 && !File.Exists(Path.Combine(page, "index.html")))
            {
                throw new InvalidOperationException($"{DashboardOptions.SectionName}:PageFolder has no index.html: run npm run build in src/dashboard-web");
            }
            await Schema.RequireReadyAsync(app.Services.GetRequiredService<NpgsqlDataSource>(), Schema.ReaderRole, ct).ConfigureAwait(false);
        }
        catch
        {
            await app.DisposeAsync().ConfigureAwait(false);
            throw;
        }
        MapEndpoints(app);
        return app;
    }

    /// <summary>The session's store: the only store any request in it may read.</summary>
    public static string? StoreOf(ClaimsPrincipal user) => user?.FindFirst(StoreClaim)?.Value;

    private static void AddServices(WebApplicationBuilder builder)
    {
        var reader = builder.Configuration.GetConnectionString(ReaderConnection);
        if (string.IsNullOrWhiteSpace(reader))
        {
            throw new InvalidOperationException($"ConnectionStrings:{ReaderConnection} is not set (environment: ConnectionStrings__{ReaderConnection})");
        }
        var services = builder.Services;
        services.AddSingleton(_ => NpgsqlDataSource.Create(reader));
        // The chart's limit is the cooler rule's (CloudService:Rules:CoolerLimitC; 5 °C unless set).
        var limit = builder.Configuration.GetSection(CloudService.Alerts.RuleOptions.SectionName).Get<CloudService.Alerts.RuleOptions>()?.CoolerLimitC ?? 5.0m;
        services.AddSingleton(sp =>
        {
            var o = sp.GetRequiredService<IOptions<DashboardOptions>>().Value;
            return new StoreReader(sp.GetRequiredService<NpgsqlDataSource>(), limit, o.Currency, TradingHours.Parse(o.StoreTimeZone, o.Opens, o.Closes, out _)!);
        });

        services.AddOptions<DashboardOptions>()
            .Bind(builder.Configuration.GetSection(DashboardOptions.SectionName))
            .ValidateDataAnnotations()
            .Validate(o => o.StoreKeys.Count > 0,
                $"{DashboardOptions.SectionName}: no StoreKeys; set CloudService__Dashboard__StoreKeys__<store ID> for each store")
            .Validate(o => o.StoreKeys.All(k => EnvelopeReader.IsId(k.Key) && k.Value.Length >= Schema.MinPasswordLength),
                $"{DashboardOptions.SectionName}: each store key needs a valid store ID and at least {Schema.MinPasswordLength} characters")
            .Validate(o => TradingHours.Parse(o.StoreTimeZone, o.Opens, o.Closes, out _) is not null,
                $"{DashboardOptions.SectionName}: StoreTimeZone, Opens or Closes is wrong: an IANA time zone such as Europe/London, and HH:mm on the half hour, Closes after Opens")
            .ValidateOnStart();

        // The keys that encrypt the cookie, in the folder named in the settings and nowhere else. Held
        // in memory they are still saved at startup, to a folder in the user's home (found by the tests).
        var keys = builder.Configuration[$"{DashboardOptions.SectionName}:{nameof(DashboardOptions.KeysFolder)}"];
        if (string.IsNullOrWhiteSpace(keys))
        {
            throw new InvalidOperationException($"{DashboardOptions.SectionName}:KeysFolder is not set (environment: CloudService__Dashboard__KeysFolder)");
        }
        services.AddDataProtection().SetApplicationName("storebridge-dashboard").PersistKeysToFileSystem(new DirectoryInfo(keys));

        // Python equivalent: Flask-Login's signed session cookie, here encrypted too.
        services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme).AddCookie();
        services.AddOptions<CookieAuthenticationOptions>(CookieAuthenticationDefaults.AuthenticationScheme)
            .Configure<IOptions<DashboardOptions>>((cookie, dashboard) =>
            {
                var insecure = dashboard.Value.AllowInsecureHttp;
                // __Host-: the browser keeps it only if it came over TLS, for this host and path /, so
                // no subdomain and no plain-HTTP page can set or replace it.
                cookie.Cookie.Name = insecure ? "storebridge-session" : "__Host-storebridge-session";
                cookie.Cookie.HttpOnly = true;                // no script in the page can read it
                cookie.Cookie.SameSite = SameSiteMode.Strict; // no other site can make the browser send it
                cookie.Cookie.SecurePolicy = insecure ? CookieSecurePolicy.SameAsRequest : CookieSecurePolicy.Always;
                cookie.Cookie.Path = "/";
                cookie.ExpireTimeSpan = TimeSpan.FromHours(dashboard.Value.SessionHours);
                cookie.SlidingExpiration = false;
                // An API answers 401; the default redirects to a sign-in page this app does not have.
                // (403, for roles, comes with sign-in.)
                cookie.Events.OnRedirectToLogin = c => Status(c.Response, StatusCodes.Status401Unauthorized);
            });
        services.AddAuthorization();

        // Python equivalent: slowapi's per-address limits.
        services.AddRateLimiter(limiter =>
        {
            limiter.RejectionStatusCode = StatusCodes.Status429TooManyRequests; // the default is 503
            limiter.AddPolicy(SignInLimit, http => PerClientPerMinute(http, o => o.SignInTriesPerMinute));
            limiter.AddPolicy(ApiLimit, http => PerClientPerMinute(http, o => o.RequestsPerMinute));
        });

        // The live hub. A page sends only the handshake and pings, tens of bytes; the default allows 32 KB.
        services.AddSignalR(hub => hub.MaximumReceiveMessageSize = 1024);
        services.TryAddSingleton(TimeProvider.System);
        services.AddHostedService(sp => new ChangeListener(reader, sp.GetRequiredService<IHubContext<StoreHub>>(),
            sp.GetRequiredService<TimeProvider>(), sp.GetRequiredService<ILogger<ChangeListener>>()));
    }

    private static void MapEndpoints(WebApplication app)
    {
        app.Use(async (http, next) =>
        {
            // A browser names the page that made a request in Origin. One from another site is refused:
            // a WebSocket is not held back by the same-origin rule, so without this a page elsewhere could
            // open the hub with the user's cookie (cross-site WebSocket hijacking). No Origin, as on a
            // same-site GET, passes.
            if (http.Request.Headers.Origin.Count > 0 && !FromThisSite(http.Request))
            {
                http.Response.StatusCode = StatusCodes.Status403Forbidden;
                return;
            }
            http.Response.Headers.XContentTypeOptions = "nosniff"; // a JSON answer is never run as a page or a script
            http.Response.Headers.ContentSecurityPolicy = ContentSecurityPolicy;
            http.Response.Headers["Referrer-Policy"] = "no-referrer"; // no store's address leaks to another site
            if (http.Request.Path.StartsWithSegments("/api"))
            {
                http.Response.Headers.CacheControl = "no-store"; // a store's data stays out of shared and browser caches
            }
            await next(http).ConfigureAwait(false);
        });
        ServePage(app);
        app.UseRouting();
        app.UseAuthentication();
        app.UseAuthorization();
        app.UseRateLimiter();

        // Python equivalent of a group: a FastAPI APIRouter with its dependencies.
        var api = app.MapGroup("/api");
        api.MapPost("/session", SignInAsync).RequireRateLimiting(SignInLimit);
        api.MapGet("/session", (ClaimsPrincipal user) => Results.Ok(new SessionView(StoreOf(user)!)))
            .RequireAuthorization().RequireRateLimiting(ApiLimit);
        api.MapDelete("/session", async (HttpContext http) =>
        {
            await http.SignOutAsync(CookieAuthenticationDefaults.AuthenticationScheme).ConfigureAwait(false);
            return Results.NoContent();
        }).RequireRateLimiting(ApiLimit);

        // Each handler reads the session's store; none takes the address's. The filter compares the two.
        var store = app.MapGroup(StoreRoutes).RequireAuthorization().RequireRateLimiting(ApiLimit).AddEndpointFilter(OnlyTheSessionsStore);
        store.MapGet("/alerts", async (ClaimsPrincipal user, StoreReader reader, CancellationToken ct) =>
            Results.Ok(await reader.AlertsAsync(StoreOf(user)!, ct).ConfigureAwait(false)));
        store.MapGet("/coolers", async (ClaimsPrincipal user, StoreReader reader, CancellationToken ct) =>
            Results.Ok(await reader.CoolersAsync(StoreOf(user)!, ct).ConfigureAwait(false)));
        store.MapGet("/health", async (ClaimsPrincipal user, StoreReader reader, CancellationToken ct) =>
            Results.Ok(await reader.HealthAsync(StoreOf(user)!, ct).ConfigureAwait(false)));
        store.MapGet("/sales", async (ClaimsPrincipal user, StoreReader reader, CancellationToken ct) =>
            Results.Ok(await reader.SalesAsync(StoreOf(user)!, ct).ConfigureAwait(false)));

        // The live hub: a session, the API's limit, WebSockets only (the browser always sends Origin
        // on them; one transport, one path to test), and closed when the session ends.
        app.MapHub<StoreHub>(HubPath, hub =>
        {
            hub.Transports = HttpTransportType.WebSockets;
            hub.CloseOnAuthenticationExpiration = true;
        }).RequireAuthorization().RequireRateLimiting(ApiLimit);
    }

    /// <summary>
    /// The page, from <see cref="DashboardOptions.PageFolder"/>: index.html at "/", always checked again
    /// (no-cache) so a new build shows at once; its scripts and styles, named by their content's hash,
    /// cached for a year. A source map is never served, even if one is in the folder.
    /// </summary>
    private static void ServePage(WebApplication app)
    {
        var folder = app.Services.GetRequiredService<IOptions<DashboardOptions>>().Value.PageFolder;
        if (folder.Length == 0)
        {
            return;
        }
        var files = new PhysicalFileProvider(Path.GetFullPath(folder));
        var types = new FileExtensionContentTypeProvider();
        types.Mappings.Remove(".map");
        app.UseDefaultFiles(new DefaultFilesOptions { FileProvider = files });
        app.UseStaticFiles(new StaticFileOptions
        {
            FileProvider = files,
            ContentTypeProvider = types,
            OnPrepareResponse = f => f.Context.Response.Headers.CacheControl =
                f.File.Name == "index.html" ? "no-cache" : "public, max-age=31536000, immutable",
        });
    }

    /// <summary>Whether Origin names this server's own host and port: <c>urlsplit(origin).netloc == host</c> in Python.</summary>
    private static bool FromThisSite(HttpRequest request) =>
        request.Headers.Origin is [{ } origin]
        && Uri.TryCreate(origin, UriKind.Absolute, out var uri)
        && string.Equals(uri.Authority, request.Host.Value, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The store check, on every URL under <see cref="StoreRoutes"/>: the store in the address must be
    /// the session's, or the answer is 404, as for a store that does not exist. Python equivalent: a
    /// FastAPI dependency on the router.
    /// </summary>
    private static async ValueTask<object?> OnlyTheSessionsStore(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var session = StoreOf(context.HttpContext.User);
        var asked = context.HttpContext.GetRouteValue("storeId") as string;
        return session is not null && asked == session ? await next(context).ConfigureAwait(false) : Results.NotFound();
    }

    private static async Task<IResult> SignInAsync(SignInRequest body, HttpContext http, IOptions<DashboardOptions> options, ILoggerFactory logs)
    {
        var store = body.Store ?? "";
        var known = options.Value.StoreKeys.TryGetValue(store, out var key);
        // In constant time, over hashes of equal length, and against a random stand-in for a store
        // with no key: how long the answer takes says nothing about which stores exist. Python
        // equivalent: hmac.compare_digest.
        var given = SHA256.HashData(Encoding.UTF8.GetBytes(body.Key ?? ""));
        var expected = known ? SHA256.HashData(Encoding.UTF8.GetBytes(key!)) : NoStoreKey;
        if (!(CryptographicOperations.FixedTimeEquals(given, expected) && known))
        {
            logs.CreateLogger("CloudService.Dashboard").LogWarning("Dashboard: a sign-in for {Store} refused",
                EnvelopeReader.IsId(store) ? store : "(not a store ID)");
            return Results.Unauthorized();
        }
        var identity = new ClaimsIdentity([new Claim(StoreClaim, store)], CookieAuthenticationDefaults.AuthenticationScheme);
        await http.SignInAsync(CookieAuthenticationDefaults.AuthenticationScheme, new ClaimsPrincipal(identity)).ConfigureAwait(false);
        return Results.NoContent();
    }

    private static RateLimitPartition<string> PerClientPerMinute(HttpContext http, Func<DashboardOptions, int> limit)
    {
        var options = http.RequestServices.GetRequiredService<IOptions<DashboardOptions>>().Value;
        return RateLimitPartition.GetFixedWindowLimiter(http.Connection.RemoteIpAddress?.ToString() ?? "unknown",
            _ => new FixedWindowRateLimiterOptions { PermitLimit = limit(options), Window = TimeSpan.FromMinutes(1), QueueLimit = 0 });
    }

    private static Task Status(HttpResponse response, int status)
    {
        response.StatusCode = status;
        return Task.CompletedTask;
    }
}
