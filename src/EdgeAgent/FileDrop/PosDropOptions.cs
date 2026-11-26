using System.ComponentModel.DataAnnotations;
using EdgeAgent.Pos;
using Microsoft.Extensions.Options;

namespace EdgeAgent.FileDrop;

/// <summary>
/// Settings for the POS file-drop connector, section <c>EdgeAgent:PosDrop</c>. Each can be set by
/// environment variable, e.g. <c>EdgeAgent__PosDrop__DropFolder=/drop/pos</c>.
/// </summary>
public sealed class PosDropOptions
{
    public const string SectionName = "EdgeAgent:PosDrop";

    [Required] public string StoreId { get; set; } = "";

    /// <summary>An IANA time zone name such as Europe/London; the till writes local times.</summary>
    [Required] public string StoreTimeZone { get; set; } = "";

    /// <summary>The till's export folder. Read only; the agent never changes it.</summary>
    [Required] public string DropFolder { get; set; } = "";

    /// <summary>The agent's own folder: ledger, lines and quarantine. Must be writable.</summary>
    [Required] public string StateFolder { get; set; } = "";

    [Required] public string FilePattern { get; set; } = "*.csv";

    /// <summary>
    /// 16 MiB: about 290 times the largest simulated 30-minute export (57,303 bytes). A judgement,
    /// not a measurement: a whole file is held in memory while it is parsed, so this bounds memory.
    /// </summary>
    [Range(typeof(long), "1", "1073741824")]
    public long MaxFileBytes { get; set; } = 16 * 1024 * 1024;

    /// <summary>
    /// How long a file must stay unchanged before it is read. Real tills: [fill in]. Kept below
    /// the 30 s heartbeat, so a finished file is read on the second tick that sees it. Equal to
    /// the tick, a tick a few milliseconds early made files wait a third tick (seen in Docker,
    /// 2026-11-25).
    /// </summary>
    [Range(1, 3600)] public int SettleSeconds { get; set; } = 20;

    /// <summary>How long a file without a final newline waits before it is read anyway.</summary>
    [Range(1, 86400)] public int UnterminatedAfterSeconds { get; set; } = 300;

    public PosColumnMap Columns { get; set; } = new();
}

/// <summary>Registers the POS file-drop connector and what it needs.</summary>
public static class PosFileDropSetup
{
    public const string LedgerFile = "pos-ledger.jsonl";

    /// <summary>
    /// An extension method: called as <c>services.AddPosFileDrop(config)</c>. Python has no direct
    /// equivalent; think of a module-level helper that takes the container as its first argument.
    /// </summary>
    public static IServiceCollection AddPosFileDrop(this IServiceCollection services, IConfiguration configuration)
    {
        // Every check runs at startup, so a wrong setting stops the agent with a clear message
        // instead of failing quietly on the first file.
        services.AddOptions<PosDropOptions>()
            .Bind(configuration.GetSection(PosDropOptions.SectionName))
            .ValidateDataAnnotations()
            .Validate(o => o.UnterminatedAfterSeconds >= o.SettleSeconds,
                "UnterminatedAfterSeconds must be at least SettleSeconds")
            .Validate(o => TimeZoneInfo.TryFindSystemTimeZoneById(o.StoreTimeZone, out _),
                "StoreTimeZone is not a time zone this machine knows; use an IANA name such as Europe/London")
            .Validate(o => Directory.Exists(o.DropFolder),
                "DropFolder does not exist; check the path or the container mount")
            .ValidateOnStart();

        services.AddSingleton(sp =>
        {
            var o = Settings(sp);
            Directory.CreateDirectory(o.StateFolder);
            return new FileLedger(Path.Combine(o.StateFolder, LedgerFile));
        });
        services.AddSingleton<IPosSink>(sp => new JsonLinesPosSink(Settings(sp).StateFolder));
        services.AddSingleton(sp =>
        {
            var o = Settings(sp);
            var time = sp.GetRequiredService<TimeProvider>();
            var scanner = new DropFolderScanner(o.DropFolder, o.FilePattern, o.MaxFileBytes,
                TimeSpan.FromSeconds(o.SettleSeconds), TimeSpan.FromSeconds(o.UnterminatedAfterSeconds), time);
            return new PosFileDropConnector(scanner, sp.GetRequiredService<FileLedger>(), sp.GetRequiredService<IPosSink>(),
                o.Columns, o.StoreId, TimeZoneInfo.FindSystemTimeZoneById(o.StoreTimeZone), time,
                sp.GetRequiredService<ILogger<PosFileDropConnector>>());
        });
        return services;
    }

    private static PosDropOptions Settings(IServiceProvider sp) => sp.GetRequiredService<IOptions<PosDropOptions>>().Value;
}
