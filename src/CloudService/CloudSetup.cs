using CloudService.Alerts;
using CloudService.Ingest;
using CloudService.Storage;
using Microsoft.Extensions.Options;
using Npgsql;

namespace CloudService;

public static class CloudSetup
{
    /// <summary>The ingest login, from the environment: <c>ConnectionStrings__Ingest</c>.</summary>
    public const string IngestConnection = "Ingest";

    /// <summary>
    /// Registers the database, the startup check and the consumer. Every setting is checked before
    /// anything starts, then the database, then the consumer reads.
    /// </summary>
    public static IServiceCollection AddCloudService(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        services.AddOptions<KafkaOptions>()
            .Bind(configuration.GetSection(KafkaOptions.SectionName))
            .ValidateDataAnnotations()
            .Validate(o => o.AllowPlaintext || (o.SaslUsername.Length > 0 && o.SaslPassword.Length > 0),
                $"{KafkaOptions.SectionName}: set SaslUsername and SaslPassword for TLS, or AllowPlaintext for a local broker")
            .ValidateOnStart();

        services.AddOptions<RuleOptions>()
            .Bind(configuration.GetSection(RuleOptions.SectionName))
            .ValidateDataAnnotations()
            .Validate(o => o.ExportFirstSlot <= o.ExportLastSlot && o.ExportLastSlot < TimeSpan.FromDays(1),
                $"{RuleOptions.SectionName}: the export slots must run from first to last within one day")
            .ValidateOnStart();

        var ingest = configuration.GetConnectionString(IngestConnection);
        if (string.IsNullOrWhiteSpace(ingest))
        {
            throw new InvalidOperationException($"ConnectionStrings:{IngestConnection} is not set (environment: ConnectionStrings__{IngestConnection})");
        }
        services.AddSingleton(_ => NpgsqlDataSource.Create(ingest));
        services.AddSingleton<IEventStore>(sp => new EventStore(sp.GetRequiredService<NpgsqlDataSource>()));
        services.AddSingleton<IAlertRules>(sp => new AlertRules(sp.GetRequiredService<NpgsqlDataSource>(),
            sp.GetRequiredService<IOptions<RuleOptions>>().Value));

        // Hosted services start in the order registered: the check first, so the consumer never runs against a wrong database.
        services.AddHostedService(sp => new StartupCheck(sp.GetRequiredService<NpgsqlDataSource>()));
        services.AddHostedService(sp =>
        {
            var o = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
            var logger = sp.GetRequiredService<ILoggerFactory>().CreateLogger("CloudService.Ingest");
            return new EventConsumer(new KafkaMessageSource(KafkaSettings.Consumer(o), o.Topic, logger),
                sp.GetRequiredService<IEventStore>(), sp.GetRequiredService<IAlertRules>(), o.BatchSize,
                sp.GetRequiredService<TimeProvider>(), logger);
        });
        return services;
    }

    private sealed class StartupCheck(NpgsqlDataSource db) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Schema.RequireReadyAsync(db, cancellationToken);

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
