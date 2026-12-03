using System.ComponentModel.DataAnnotations;
using System.Text;
using Confluent.Kafka;
using EdgeAgent.Storage;
using Microsoft.Extensions.Options;

namespace EdgeAgent.Sending;

/// <summary>Settings for sending to Kafka, section <c>EdgeAgent:Kafka</c>.</summary>
public sealed class KafkaOptions
{
    public const string SectionName = "EdgeAgent:Kafka";

    /// <summary>Off unless set: the agent then stores every event and sends none.</summary>
    public bool Enabled { get; set; }

    /// <summary>host:port. For Event Hubs, the namespace's <c>…servicebus.windows.net:9093</c>.</summary>
    [Required]
    public string BootstrapServers { get; set; } = "";

    [Required]
    public string Topic { get; set; } = "store-events";

    /// <summary>Unencrypted and unauthenticated: only for the local broker on a private Docker network. Never set in a store.</summary>
    public bool AllowPlaintext { get; set; }

    /// <summary>For TLS with a password (SASL PLAIN). For Event Hubs, the literal <c>$ConnectionString</c>.</summary>
    public string SaslUsername { get; set; } = "";

    /// <summary>From the environment or a secret store; never in appsettings.json or git.</summary>
    public string SaslPassword { get; set; } = "";

    [Range(1, 10_000)]
    public int BatchSize { get; set; } = 500;

    /// <summary>
    /// How long Kafka has to acknowledge a message before its batch counts as failed and is tried again;
    /// the broker is told the same. Event Hubs needs more than 20 s; Microsoft recommends 60.
    /// </summary>
    [Range(1, 3600)]
    public int AckTimeoutSeconds { get; set; } = 30;

    /// <summary>How often the agent tells the cloud what waits at the store (<see cref="AgentStatus"/>, ADR 018); 0 sends none.</summary>
    [Range(0, 3600)]
    public int StatusEverySeconds { get; set; } = 60;
}

public static class KafkaSetup
{
    /// <summary>Registers the sender when Kafka is enabled; every setting is checked at startup.</summary>
    public static void AddKafka(IServiceCollection services, IConfiguration configuration)
    {
        var section = configuration.GetSection(KafkaOptions.SectionName);
        if (!section.GetValue("Enabled", false))
        {
            return;
        }

        services.AddOptions<KafkaOptions>()
            .Bind(section)
            .ValidateDataAnnotations()
            .Validate(o => o.AllowPlaintext || (o.SaslUsername.Length > 0 && o.SaslPassword.Length > 0),
                $"{KafkaOptions.SectionName}: set SaslUsername and SaslPassword for TLS, or AllowPlaintext for a local broker")
            .ValidateOnStart();

        services.AddHostedService(sp =>
        {
            var o = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
            var agent = sp.GetRequiredService<IOptions<EdgeAgentOptions>>().Value;
            var storeId = agent.StoreId;
            var logger = sp.GetRequiredService<ILoggerFactory>().CreateLogger("EdgeAgent.Kafka");
            var settings = ProducerSettings(o, storeId);
            return new OutboxSender(sp.GetRequiredService<Outbox>(), () => new KafkaPublisher(settings, o.Topic, logger),
                o.BatchSize, storeId, sp.GetRequiredService<TimeProvider>(), logger,
                o.StatusEverySeconds > 0 ? TimeSpan.FromSeconds(o.StatusEverySeconds) : null, agent.StoreTimeZone);
        });
    }

    /// <summary>What the producer promises.</summary>
    public static ProducerConfig ProducerSettings(KafkaOptions o, string storeId)
    {
        ArgumentNullException.ThrowIfNull(o);
        var settings = new ProducerConfig
        {
            BootstrapServers = o.BootstrapServers,
            ClientId = $"storebridge-edge-agent-{storeId}", // names the store in the broker's logs
            EnableIdempotence = true,  // a retry inside the client never writes a message twice, and order holds
            Acks = Acks.All,           // acknowledged once every in-sync copy has it
            MessageTimeoutMs = o.AckTimeoutSeconds * 1000,
            RequestTimeoutMs = o.AckTimeoutSeconds * 1000, // how long the broker may take to acknowledge: the same wait
            MessageMaxBytes = OutboxSender.MaxMessageBytes,
            LogConnectionClose = false, // a broker closing an idle connection is not news
            SecurityProtocol = o.AllowPlaintext ? SecurityProtocol.Plaintext : SecurityProtocol.SaslSsl,
        };
        ForEventHubs(settings);
        if (!o.AllowPlaintext)
        {
            (settings.SaslMechanism, settings.SaslUsername, settings.SaslPassword) = (SaslMechanism.Plain, o.SaslUsername, o.SaslPassword);
        }
        return settings;
    }

    /// <summary>
    /// What Event Hubs' Kafka endpoint needs of a librdkafka client (Microsoft Learn, "Apache Kafka client
    /// configurations for Azure Event Hubs"): Azure closes a connection idle for 240 s, so keep-alives on
    /// and metadata refreshed sooner. Harmless against any other broker, so set for all (ADR 019).
    /// </summary>
    public static void ForEventHubs(ClientConfig settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        settings.SocketKeepaliveEnable = true;
        settings.MetadataMaxAgeMs = 180_000;
    }
}

/// <summary>Kafka through Confluent's client, with librdkafka underneath.</summary>
public sealed class KafkaPublisher : IEventPublisher
{
    private readonly IProducer<string, byte[]> _producer;
    private readonly string _topic;

    public KafkaPublisher(ProducerConfig settings, string topic, ILogger logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentNullException.ThrowIfNull(logger);
        _topic = topic;
        _producer = new ProducerBuilder<string, byte[]>(settings)
            // librdkafka's own lines are detail: the sender logs one warning per failed batch, not one per reconnect.
            .SetLogHandler((_, m) => logger.LogDebug("librdkafka {Facility}: {Message}", m.Facility, m.Message))
            .SetErrorHandler((_, e) => logger.Log(e.IsFatal ? LogLevel.Error : LogLevel.Debug, "librdkafka: {Reason} ({Code})", e.Reason, e.Code))
            .Build();
    }

    public async Task PublishAsync(string key, byte[] value, string? traceParent = null)
    {
        // The W3C name, so any OpenTelemetry consumer would join the trace too (ADR 020).
        var headers = traceParent is null ? null : new Headers { { "traceparent", Encoding.ASCII.GetBytes(traceParent) } };
        try
        {
            await _producer.ProduceAsync(_topic, new Message<string, byte[]> { Key = key, Value = value, Headers = headers }).ConfigureAwait(false);
        }
        catch (KafkaException e)
        {
            throw new PublishException($"{e.Error.Code}: {e.Error.Reason}", e.Error.IsFatal, e);
        }
    }

    public void Dispose() => _producer.Dispose();
}
