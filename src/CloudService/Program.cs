using CloudService;
using CloudService.Storage;
using Npgsql;

// `CloudService migrate`: applies the schema as the database's admin and sets the two roles'
// passwords, then exits (ADR 013). Run once per deploy, before the service; the service itself
// never holds the admin password.
if (args is ["migrate", .. var rest])
{
    var settings = new ConfigurationBuilder().AddEnvironmentVariables().AddCommandLine(rest).Build();
    string Setting(string name) => settings[name] is { Length: > 0 } value ? value
        : throw new InvalidOperationException($"{name} is not set (environment: {name.Replace(":", "__", StringComparison.Ordinal)})");

    await using var admin = NpgsqlDataSource.Create(Setting("ConnectionStrings:Admin"));
    await Schema.MigrateAsync(admin, Setting("CloudService:Database:IngestPassword"), Setting("CloudService:Database:ReaderPassword"), CancellationToken.None);
    Console.WriteLine($"Schema at version {Schema.Version}; role passwords set.");
    return;
}

// `CloudService rules`: what the alert rules find in everything stored, one JSON line per alert,
// without storing it. The evaluation runs it once per candidate N (ADR 014):
//   CloudService rules --CloudService:Rules:CoolerMinutes=45
if (args is ["rules", .. var options])
{
    var settings = new ConfigurationBuilder()
        .AddJsonFile("appsettings.json", optional: true).AddEnvironmentVariables().AddCommandLine(options).Build();
    var ingest = settings.GetConnectionString(CloudSetup.IngestConnection)
        ?? throw new InvalidOperationException($"ConnectionStrings:{CloudSetup.IngestConnection} is not set");
    var rules = settings.GetSection(CloudService.Alerts.RuleOptions.SectionName).Get<CloudService.Alerts.RuleOptions>() ?? new();
    System.ComponentModel.DataAnnotations.Validator.ValidateObject(rules, new(rules), validateAllProperties: true);
    await using var db = NpgsqlDataSource.Create(ingest);
    foreach (var alert in await new CloudService.Alerts.AlertRules(db, rules).FindAsync(null, CancellationToken.None))
    {
        Console.WriteLine(System.Text.Json.JsonSerializer.Serialize(alert));
    }
    return;
}

// `CloudService serve`: the dashboard's server (ADR 016), its own container. It logs in as
// storebridge_reader only, so the process with the open port can read one store at a time.
if (args is ["serve", .. var serveArgs])
{
    await using var app = await CloudService.Dashboard.DashboardApp.BuildAsync(serveArgs, AppContext.BaseDirectory);
    await app.RunAsync();
    return;
}

// The consumer: reads Kafka, stores in PostgreSQL, logged in as storebridge_ingest. No port.
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddCloudService(builder.Configuration);
// Each file's trace continued from the agent's, to the alert (ADR 020); sent to Azure Monitor only
// when APPLICATIONINSIGHTS_CONNECTION_STRING is set.
builder.Services.AddTracing(builder.Configuration);
await builder.Build().RunAsync();
