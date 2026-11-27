using System.ComponentModel.DataAnnotations;
using EdgeAgent.Csv;
using EdgeAgent.Pos;
using EdgeAgent.Scheduling;
using EdgeAgent.Sensors;
using Microsoft.Extensions.Options;

namespace EdgeAgent.FileDrop;

/// <summary>
/// Settings every file-drop feed has. Each can be set by environment variable, e.g.
/// <c>EdgeAgent__PosDrop__DropFolder=/feeds/pos</c>.
/// </summary>
public abstract class FileDropOptions
{
    /// <summary>False leaves the feed out entirely, e.g. a store with no sensor gateway.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>The export folder. Read only; the agent never changes it.</summary>
    public string DropFolder { get; set; } = "";

    [Required] public string FilePattern { get; set; } = "*.csv";

    /// <summary>
    /// 16 MiB: about 290 times the largest simulated 30-minute POS export (57,303 bytes). A
    /// judgement, not a measurement: a whole file is held in memory while it is parsed, so this
    /// bounds memory.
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
}

/// <summary>The till's POS exports, section <c>EdgeAgent:PosDrop</c>.</summary>
public sealed class PosDropOptions : FileDropOptions
{
    public const string SectionName = "EdgeAgent:PosDrop";
    public PosColumnMap Columns { get; set; } = new();
}

/// <summary>The cooler sensors' exports, section <c>EdgeAgent:CoolerDrop</c>.</summary>
public sealed class CoolerDropOptions : FileDropOptions
{
    public const string SectionName = "EdgeAgent:CoolerDrop";
    public SensorColumnMap Columns { get; set; } = new();
}

/// <summary>Registers the agent's settings and every enabled file-drop feed.</summary>
public static class FileDropSetup
{
    // The files each feed keeps in the agent's state folder.
    public const string PosLedgerFile = "pos-ledger.jsonl";
    public const string PosLinesFile = "pos-lines.jsonl";
    public const string PosQuarantineFile = "pos-quarantine.jsonl";
    public const string CoolerLedgerFile = "cooler-ledger.jsonl";
    public const string CoolerReadingsFile = "cooler-readings.jsonl";
    public const string CoolerQuarantineFile = "cooler-quarantine.jsonl";

    /// <summary>
    /// An extension method: called as <c>services.AddEdgeAgent(config)</c>. Python has no direct
    /// equivalent; think of a module-level helper that takes the container as its first argument.
    /// </summary>
    public static IServiceCollection AddEdgeAgent(this IServiceCollection services, IConfiguration configuration)
    {
        // Every check runs at startup, so a wrong setting stops the agent with a clear message
        // instead of failing quietly on the first file.
        services.AddOptions<EdgeAgentOptions>()
            .Bind(configuration.GetSection(EdgeAgentOptions.SectionName))
            .ValidateDataAnnotations()
            .Validate(o => TimeZoneInfo.TryFindSystemTimeZoneById(o.StoreTimeZone, out _),
                "StoreTimeZone is not a time zone this machine knows; use an IANA name such as Europe/London")
            .ValidateOnStart();

        AddFileDrop<PosDropOptions, PosLine>(services, configuration, PosDropOptions.SectionName, "POS",
            PosLedgerFile, PosLinesFile, PosQuarantineFile, (o, agent) =>
            {
                var zone = TimeZoneInfo.FindSystemTimeZoneById(agent.StoreTimeZone);
                return (csv, file) => PosCsvParser.Parse(csv, o.Columns, agent.StoreId, file, zone);
            });
        AddFileDrop<CoolerDropOptions, SensorReading>(services, configuration, CoolerDropOptions.SectionName, "Cooler",
            CoolerLedgerFile, CoolerReadingsFile, CoolerQuarantineFile,
            (o, agent) => (csv, file) => SensorCsvParser.Parse(csv, o.Columns, agent.StoreId, file));
        SchedulingSetup.AddSchedulingApi(services, configuration);
        return services;
    }

    private static void AddFileDrop<TOptions, T>(
        IServiceCollection services, IConfiguration configuration, string section, string name,
        string ledgerFile, string recordsFile, string quarantineFile,
        Func<TOptions, EdgeAgentOptions, FileParser<T>> parser)
        where TOptions : FileDropOptions // `where`: TOptions must be a FileDropOptions.
        where T : IFileRecord
    {
        if (!configuration.GetSection(section).GetValue("Enabled", true))
        {
            return;
        }

        services.AddOptions<TOptions>()
            .Bind(configuration.GetSection(section))
            .ValidateDataAnnotations()
            .Validate(o => o.UnterminatedAfterSeconds >= o.SettleSeconds,
                $"{section}: UnterminatedAfterSeconds must be at least SettleSeconds")
            .Validate(o => !string.IsNullOrWhiteSpace(o.DropFolder) && Directory.Exists(o.DropFolder),
                $"{section}: DropFolder does not exist; check the path or the container mount")
            .ValidateOnStart();

        // Keyed: each feed has its own ledger and store, told apart by the section name.
        services.AddKeyedSingleton(section, (sp, _) =>
        {
            var agent = Agent(sp);
            Directory.CreateDirectory(agent.StateFolder);
            return new FileLedger(Path.Combine(agent.StateFolder, ledgerFile));
        });
        services.AddKeyedSingleton<IRecordSink<T>>(section, (sp, _) =>
            new JsonLinesSink<T>(Agent(sp).StateFolder, recordsFile, quarantineFile));
        services.AddSingleton<IConnector>(sp =>
        {
            var o = sp.GetRequiredService<IOptions<TOptions>>().Value;
            var agent = Agent(sp);
            var time = sp.GetRequiredService<TimeProvider>();
            var scanner = new DropFolderScanner(o.DropFolder, o.FilePattern, o.MaxFileBytes,
                TimeSpan.FromSeconds(o.SettleSeconds), TimeSpan.FromSeconds(o.UnterminatedAfterSeconds), time);
            return new FileDropConnector<T>(name, scanner,
                sp.GetRequiredKeyedService<FileLedger>(section), sp.GetRequiredKeyedService<IRecordSink<T>>(section),
                parser(o, agent), agent.StoreId, time,
                sp.GetRequiredService<ILoggerFactory>().CreateLogger($"EdgeAgent.{name}Drop"));
        });
    }

    private static EdgeAgentOptions Agent(IServiceProvider sp) => sp.GetRequiredService<IOptions<EdgeAgentOptions>>().Value;
}
