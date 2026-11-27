using System.ComponentModel.DataAnnotations;

namespace EdgeAgent;

/// <summary>
/// Settings for the edge agent, read from configuration (appsettings.json, environment
/// variables, command line) rather than hard-coded.
/// Python equivalent: a pydantic-settings BaseSettings class.
/// </summary>
public sealed class EdgeAgentOptions
{
    /// <summary>The configuration section these settings are bound from.</summary>
    public const string SectionName = "EdgeAgent";

    /// <summary>
    /// Seconds between heartbeats. A store's link can be slow, so this is tunable per site
    /// without a rebuild. Validated at startup: a nonsense value fails fast and loudly
    /// instead of producing a silently dead agent.
    /// </summary>
    [Range(1, 3600)]
    public int HeartbeatSeconds { get; set; } = 30;

    /// <summary>The store this agent runs in. Every record it produces carries this ID.</summary>
    [Required] public string StoreId { get; set; } = "";

    /// <summary>An IANA time zone name such as Europe/London; tills write local times.</summary>
    [Required] public string StoreTimeZone { get; set; } = "";

    /// <summary>The agent's own folder: ledgers, records and quarantine. Must be writable.</summary>
    [Required] public string StateFolder { get; set; } = "";
}
