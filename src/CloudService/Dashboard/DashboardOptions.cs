using System.ComponentModel.DataAnnotations;

namespace CloudService.Dashboard;

/// <summary>The dashboard's settings (ADR 016). The store keys come from the environment, never from a file in git.</summary>
public sealed class DashboardOptions
{
    public const string SectionName = "CloudService:Dashboard";

    /// <summary>
    /// Each store's access key, by store ID, until sign-in (Microsoft Entra ID) replaces it:
    /// <c>CloudService__Dashboard__StoreKeys__STORE-001</c>. Random, at least 16 characters.
    /// Python equivalent: a <c>dict[str, str]</c> read from the environment.
    /// </summary>
    public Dictionary<string, string> StoreKeys { get; set; } = new(StringComparer.Ordinal);

    /// <summary>Sign-in tries per client address per minute, right or wrong, before 429 (an assumption).</summary>
    [Range(1, 1000)]
    public int SignInTriesPerMinute { get; set; } = 5;

    /// <summary>API requests per client address per minute before 429 (an assumption).</summary>
    [Range(1, 100_000)]
    public int RequestsPerMinute { get; set; } = 120;

    /// <summary>How long a session lasts: one shift (an assumption). Using it does not extend it.</summary>
    [Range(1, 24)]
    public int SessionHours { get; set; } = 8;

    /// <summary>
    /// Where the keys that encrypt the session cookie are kept (ASP.NET Core Data Protection), so a
    /// restart does not sign everyone out: a volume in Compose; in Azure, Blob Storage protected by Key
    /// Vault. Required: without it ASP.NET Core picks a folder in the user's home by itself.
    /// </summary>
    public string KeysFolder { get; set; } = "";

    /// <summary>
    /// The built page (src/dashboard-web, <c>npm run build</c>): served from this folder, which must
    /// hold an index.html. Unset, serve answers the API and the hub only.
    /// </summary>
    public string PageFolder { get; set; } = "";

    /// <summary>
    /// The tills' currency, as an ISO 4217 code: the sales panel shows amounts in it. One for the whole
    /// deployment: the cloud is not told a store's currency, and the simulated store is in the UK.
    /// </summary>
    [RegularExpression("^[A-Z]{3}$")]
    public string Currency { get; set; } = "GBP";

    /// <summary>
    /// The store's time zone, an IANA name: the same as the agent's <c>EdgeAgent:StoreTimeZone</c>. The
    /// sales panel's day and half hours are the store's. With <see cref="Opens"/> and
    /// <see cref="Closes"/>, one for the whole deployment: the cloud has no list of stores' hours yet.
    /// </summary>
    public string StoreTimeZone { get; set; } = "Europe/London";

    /// <summary>When the store opens, HH:mm on the half hour, by its clock (an assumption: the simulator's hours).</summary>
    public string Opens { get; set; } = "07:00";

    /// <summary>When the store closes, HH:mm on the half hour, after <see cref="Opens"/>; 24:00 for midnight.</summary>
    public string Closes { get; set; } = "22:00";

    /// <summary>
    /// Plain HTTP, for the local demo on 127.0.0.1 only: the cookie is then sent without TLS, so it
    /// loses <c>Secure</c> and the <c>__Host-</c> prefix. Off unless set.
    /// </summary>
    public bool AllowInsecureHttp { get; set; }
}
