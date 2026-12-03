using System.Diagnostics;
using System.Text;
using Azure.Monitor.OpenTelemetry.Exporter;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace CloudService;

/// <summary>
/// The cloud's part of each file's trace (ADR 020): a span for storing a file's events, a child of
/// the edge agent's send span named in each message's <c>traceparent</c> header, and a span for each
/// alert, a child of its evidence's store span. Each stored event and alert keeps its span's context,
/// so an alert leads back to the file. A span says which file and how many, never what a row held.
/// </summary>
public static class Tracing
{
    public const string SourceName = "StoreBridge.CloudService";

    /// <summary>Where the cloud's spans start; made only while something listens: the host below, or a test.</summary>
    public static readonly ActivitySource Source = new(SourceName);

    /// <summary>The message header the agent writes: the W3C name.</summary>
    public const string Header = "traceparent";

    public const string ConnectionSetting = "APPLICATIONINSIGHTS_CONNECTION_STRING";

    /// <summary>
    /// A header from a store, checked: a W3C <c>traceparent</c> of version 00, written back from what was
    /// parsed, so nothing else reaches the database or a span. Anything else is null: the message is
    /// stored as usual, outside any trace. Python: <c>re.fullmatch(r"00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}", h)</c>.
    /// </summary>
    public static string? TraceParent(byte[]? header)
    {
        if (header is not { Length: 55 } || header[0] != (byte)'0' || header[1] != (byte)'0'
            || !ActivityContext.TryParse(Encoding.ASCII.GetString(header), null, isRemote: true, out var context))
        {
            return null;
        }
        return Format(context);
    }

    /// <summary>A span's context as a <c>traceparent</c>.</summary>
    public static string Format(ActivityContext context) =>
        $"00-{context.TraceId.ToHexString()}-{context.SpanId.ToHexString()}-{(context.TraceFlags.HasFlag(ActivityTraceFlags.Recorded) ? "01" : "00")}";

    /// <summary>A stored <c>traceparent</c> as a context to continue; false if there is none.</summary>
    public static bool TryParse(string? traceParent, out ActivityContext context)
    {
        context = default;
        return traceParent is { Length: 55 } && ActivityContext.TryParse(traceParent, null, isRemote: true, out context);
    }

    /// <summary>
    /// Spans are always made, so stored events and alerts keep their trace; they leave the process only
    /// when <see cref="ConnectionSetting"/> is set, with the same exporter settings as the agent's.
    /// </summary>
    public static void AddTracing(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        var connection = configuration[ConnectionSetting];
        services.AddOpenTelemetry()
            // Named here, so Azure never shows this computer's name.
            .ConfigureResource(r => r.AddService("storebridge-cloud", serviceInstanceId: "consumer", autoGenerateServiceInstanceId: false))
            .WithTracing(t =>
            {
                t.AddSource(SourceName);
                if (!string.IsNullOrWhiteSpace(connection))
                {
                    // Microsoft's usage statistics about the exporter off (see the agent's Tracing.NoUsageStatistics).
                    if (Environment.GetEnvironmentVariable("APPLICATIONINSIGHTS_STATSBEAT_DISABLED") is null)
                    {
                        Environment.SetEnvironmentVariable("APPLICATIONINSIGHTS_STATSBEAT_DISABLED", "true");
                    }
                    t.AddAzureMonitorTraceExporter(o => AzureMonitor(o, connection));
                }
            });
    }

    /// <summary>
    /// Every trace kept (the exporter's default keeps 5 a second); only spans sent: no live metrics,
    /// standard metrics or performance counters. The same as the agent's (ADR 020).
    /// </summary>
    public static void AzureMonitor(AzureMonitorExporterOptions o, string connection)
    {
        ArgumentNullException.ThrowIfNull(o);
        o.ConnectionString = connection;
        (o.SamplingRatio, o.TracesPerSecond) = (1.0F, null);
        o.EnableLiveMetrics = false;
        o.EnableStandardMetrics = false;
        o.EnablePerformanceCounters = false;
    }
}
