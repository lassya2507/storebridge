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
}
