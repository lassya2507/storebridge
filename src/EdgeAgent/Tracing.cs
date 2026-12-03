using System.Diagnostics;
using Azure.Monitor.OpenTelemetry.Exporter;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace EdgeAgent;

/// <summary>
/// The agent's part of one trace per file (ADR 020): a span for reading the file, then one for each
/// batch that sends its events. Each event keeps its read span's context in the outbox, and each
/// message carries its send span's context to the cloud in a <c>traceparent</c> header, so the
/// cloud's spans join the same trace. A span says which file and how many rows, never what a row
/// held. Python equivalent: <c>opentelemetry.trace.get_tracer(...).start_as_current_span(...)</c>.
/// </summary>
public static class Tracing
{
    public const string SourceName = "StoreBridge.EdgeAgent";

    /// <summary>Where the agent's spans start. A span is made only while something listens: the host below, or a test.</summary>
    public static readonly ActivitySource Source = new(SourceName);

    /// <summary>The setting that turns on sending spans to Azure Monitor: Application Insights' connection string.</summary>
    public const string ConnectionSetting = "APPLICATIONINSIGHTS_CONNECTION_STRING";

    /// <summary>
    /// The current span as a W3C <c>traceparent</c> (<c>00-</c>trace ID<c>-</c>span ID<c>-</c>flags), as
    /// the outbox stores it; null when no span is current.
    /// </summary>
    public static string? CurrentTraceParent => Activity.Current is { IdFormat: ActivityIdFormat.W3C } span ? span.Id : null;

    /// <summary>A stored <c>traceparent</c> as the context a span can continue; false if it is not one.</summary>
    public static bool TryParse(string? traceParent, out ActivityContext context)
    {
        context = default;
        return traceParent is { Length: 55 } && ActivityContext.TryParse(traceParent, null, isRemote: true, out context);
    }

    /// <summary>
    /// Spans are always made, so every event carries its trace through the outbox, Kafka and the
    /// cloud. They leave the process only when <see cref="ConnectionSetting"/> is set: then to Azure
    /// Monitor, every trace kept (a store-day is about 42 files), and nothing else sent: no live
    /// metrics, no standard metrics or performance counters, no usage statistics for Microsoft.
    /// </summary>
    public static void AddTracing(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        var connection = configuration[ConnectionSetting];
        var store = configuration[$"{EdgeAgentOptions.SectionName}:StoreId"];
        services.AddOpenTelemetry()
            // The store names the instance, so Azure shows the store and never this computer's name.
            .ConfigureResource(r => r.AddService("storebridge-edge-agent", serviceInstanceId: store ?? "unknown", autoGenerateServiceInstanceId: false))
            .WithTracing(t =>
            {
                t.AddSource(SourceName);
                if (!string.IsNullOrWhiteSpace(connection))
                {
                    NoUsageStatistics();
                    t.AddAzureMonitorTraceExporter(o => AzureMonitor(o, connection));
                }
            });
    }

    /// <summary>The exporter's settings, shared with the cloud service's (ADR 020).</summary>
    public static void AzureMonitor(AzureMonitorExporterOptions o, string connection)
    {
        ArgumentNullException.ThrowIfNull(o);
        o.ConnectionString = connection;
        // The exporter's default keeps 5 traces a second and drops the rest: a store's files arrive
        // together, so most would be lost. Every trace is kept; the workspace's daily cap bounds the cost.
        (o.SamplingRatio, o.TracesPerSecond) = (1.0F, null);
        o.EnableLiveMetrics = false;
        o.EnableStandardMetrics = false;
        o.EnablePerformanceCounters = false;
    }

    /// <summary>
    /// The exporter also sends Microsoft usage statistics about itself ("Statsbeat"); its option is
    /// internal, so it is turned off by the variable the exporter reads (named in its 1.10.0 binary;
    /// that nothing is sent is not observed here, ADR 020). Left alone if the environment set it.
    /// </summary>
    public static void NoUsageStatistics()
    {
        if (Environment.GetEnvironmentVariable("APPLICATIONINSIGHTS_STATSBEAT_DISABLED") is null)
        {
            Environment.SetEnvironmentVariable("APPLICATIONINSIGHTS_STATSBEAT_DISABLED", "true");
        }
    }
}
