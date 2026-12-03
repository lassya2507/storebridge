using System.ComponentModel.DataAnnotations;
using Confluent.Kafka;

namespace CloudService.Ingest;

/// <summary>Settings for reading Kafka, section <c>CloudService:Kafka</c>.</summary>
public sealed class KafkaOptions
{
    public const string SectionName = "CloudService:Kafka";

    /// <summary>host:port. For Event Hubs, the namespace's <c>…servicebus.windows.net:9093</c>.</summary>
    [Required]
    public string BootstrapServers { get; set; } = "";

    [Required]
    public string Topic { get; set; } = "store-events";

    /// <summary>Kafka remembers how far this group has read. A new name starts from the oldest message.</summary>
    [Required]
    public string GroupId { get; set; } = "storebridge-cloud";

    /// <summary>Unencrypted and unauthenticated: only for the local broker on a private Docker network.</summary>
    public bool AllowPlaintext { get; set; }

    /// <summary>For TLS with a password (SASL PLAIN). For Event Hubs, the literal <c>$ConnectionString</c>.</summary>
    public string SaslUsername { get; set; } = "";

    /// <summary>From the environment or a secret store; never in appsettings.json or git.</summary>
    public string SaslPassword { get; set; } = "";

    [Range(1, 10_000)]
    public int BatchSize { get; set; } = 500;
}

public static class KafkaSettings
{
    /// <summary>What the consumer promises: a message is committed only after the service marked it done.</summary>
    public static ConsumerConfig Consumer(KafkaOptions o)
    {
        ArgumentNullException.ThrowIfNull(o);
        var settings = new ConsumerConfig
        {
            BootstrapServers = o.BootstrapServers,
            GroupId = o.GroupId,
            ClientId = "storebridge-cloud",
            // The two switches (ADR 013, decision 3). Stored: only what the service marks done,
            // after PostgreSQL commits. Committed: what was stored, every 5 s and on Close().
            EnableAutoOffsetStore = false,
            EnableAutoCommit = true,
            AutoCommitIntervalMs = 5000,
            // A group Kafka has no record of starts from the oldest message, not from the next new one.
            AutoOffsetReset = AutoOffsetReset.Earliest,
            LogConnectionClose = false,
            SecurityProtocol = o.AllowPlaintext ? SecurityProtocol.Plaintext : SecurityProtocol.SaslSsl,
            // What Event Hubs' Kafka endpoint needs (Microsoft Learn, "Apache Kafka client configurations
            // for Azure Event Hubs"), harmless elsewhere (ADR 019): Azure closes a connection idle for
            // 240 s, so keep-alives on and metadata refreshed sooner; a dead member noticed in 30 s, not 45.
            SocketKeepaliveEnable = true,
            MetadataMaxAgeMs = 180_000,
            SessionTimeoutMs = 30_000,
        };
        if (!o.AllowPlaintext)
        {
            (settings.SaslMechanism, settings.SaslUsername, settings.SaslPassword) = (SaslMechanism.Plain, o.SaslUsername, o.SaslPassword);
        }
        return settings;
    }
}

/// <summary>Kafka through Confluent's client. Keys and values stay bytes: the store decides what they mean.</summary>
public sealed class KafkaMessageSource : IMessageSource
{
    private readonly IConsumer<byte[], byte[]> _consumer;
    private readonly ILogger _logger;

    public KafkaMessageSource(ConsumerConfig settings, string topic, ILogger logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _consumer = new ConsumerBuilder<byte[], byte[]>(settings)
            .SetLogHandler((_, m) => logger.LogDebug("librdkafka {Facility}: {Message}", m.Facility, m.Message))
            .SetErrorHandler((_, e) => logger.Log(e.IsFatal ? LogLevel.Error : LogLevel.Debug, "librdkafka: {Reason} ({Code})", e.Reason, e.Code))
            .SetPartitionsAssignedHandler((_, ps) => logger.LogInformation("Kafka: reading partitions {Partitions}", string.Join(", ", ps.Select(p => p.Partition.Value))))
            .SetPartitionsRevokedHandler((_, ps) => logger.LogInformation("Kafka: partitions {Partitions} handed back", string.Join(", ", ps.Select(p => p.Partition.Value))))
            .Build();
        _consumer.Subscribe(topic);
    }

    public IReadOnlyList<KafkaMessage> Next(int max, TimeSpan wait, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var batch = new List<KafkaMessage>();
        try
        {
            for (var r = _consumer.Consume(wait); r is { IsPartitionEOF: false }; r = _consumer.Consume(TimeSpan.Zero))
            {
                var traceParent = r.Message.Headers?.TryGetLastBytes(Tracing.Header, out var header) == true ? Tracing.TraceParent(header) : null;
                batch.Add(new KafkaMessage(r.Topic, r.Partition.Value, r.Offset.Value, r.Message.Key, r.Message.Value, traceParent));
                if (batch.Count == max || ct.IsCancellationRequested)
                {
                    break;
                }
            }
        }
        catch (ConsumeException e) when (!e.Error.IsFatal)
        {
            // What was read so far is returned; the rest comes in the next call.
            _logger.LogWarning("Kafka: reading failed ({Reason}); trying again", e.Error.Reason);
        }
        return batch;
    }

    public void Done(IReadOnlyList<KafkaMessage> batch)
    {
        ArgumentNullException.ThrowIfNull(batch);
        foreach (var last in batch.GroupBy(m => (m.Topic, m.Partition)).Select(g => g.MaxBy(m => m.Offset)!))
        {
            try
            {
                // The next offset to read: a consumer at N has consumed everything up to N - 1.
                _consumer.StoreOffset(new TopicPartitionOffset(last.Topic, last.Partition, last.Offset + 1));
            }
            catch (KafkaException e)
            {
                // Typically the partition moved to another consumer, which reads from the last commit:
                // a re-read, never a loss.
                _logger.LogWarning("Kafka: partition {Partition} not marked done ({Reason}); its messages may be read again",
                    last.Partition, e.Error.Reason);
            }
        }
    }

    public void Close() => _consumer.Close();

    public void Dispose() => _consumer.Dispose();
}
