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

// The service: reads Kafka, stores in PostgreSQL. The API and SignalR (item 6) join this host.
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddCloudService(builder.Configuration);
await builder.Build().RunAsync();
