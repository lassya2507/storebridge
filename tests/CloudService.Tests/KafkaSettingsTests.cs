using CloudService.Ingest;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace CloudService.Tests;

/// <summary>What the consumer promises Kafka, and the settings it refuses to start with.</summary>
public sealed class KafkaSettingsTests
{
    [Fact]
    public void Offsets_are_stored_only_by_the_service_and_committed_by_the_client()
    {
        var c = KafkaSettings.Consumer(new KafkaOptions { BootstrapServers = "kafka:19092", AllowPlaintext = true });

        Assert.False(c.EnableAutoOffsetStore); // never "done" just because Kafka handed it over
        Assert.True(c.EnableAutoCommit);       // what the service stored is committed in the background
        Assert.Equal(5000, c.AutoCommitIntervalMs);
        Assert.Equal(AutoOffsetReset.Earliest, c.AutoOffsetReset); // a new group starts from the oldest message
        Assert.Equal("storebridge-cloud", c.GroupId);
    }

    /// <summary>Microsoft's values for Event Hubs' Kafka endpoint, on every broker (ADR 019).</summary>
    [Fact]
    public void The_consumer_keeps_its_connection_alive_as_Event_Hubs_needs()
    {
        var c = KafkaSettings.Consumer(new KafkaOptions { BootstrapServers = "ns.servicebus.windows.net:9093", SaslUsername = "$ConnectionString", SaslPassword = "secret" });

        Assert.True(c.SocketKeepaliveEnable);  // Azure closes a connection idle for 240 s
        Assert.Equal(180_000, c.MetadataMaxAgeMs); // must be under 240 s
        Assert.Equal(30_000, c.SessionTimeoutMs);  // Microsoft's value; librdkafka's default is 45 s
    }

    [Fact]
    public void Plain_Kafka_only_when_allowed_otherwise_TLS_with_a_password()
    {
        var plain = KafkaSettings.Consumer(new KafkaOptions { BootstrapServers = "kafka:19092", AllowPlaintext = true });
        var tls = KafkaSettings.Consumer(new KafkaOptions { BootstrapServers = "ns.servicebus.windows.net:9093", SaslUsername = "$ConnectionString", SaslPassword = "secret" });

        Assert.Equal(SecurityProtocol.Plaintext, plain.SecurityProtocol);
        Assert.Null(plain.SaslPassword);
        Assert.Equal((SecurityProtocol.SaslSsl, SaslMechanism.Plain, "secret"), (tls.SecurityProtocol, tls.SaslMechanism, tls.SaslPassword));
    }

    [Fact]
    public void Kafka_without_TLS_credentials_or_AllowPlaintext_is_refused()
    {
        using var services = Services(new() { ["CloudService:Kafka:BootstrapServers"] = "kafka:19092" });

        var e = Assert.Throws<OptionsValidationException>(() => services.GetRequiredService<IOptions<KafkaOptions>>().Value);
        Assert.Contains("SaslUsername and SaslPassword", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void No_database_login_is_refused_before_the_service_starts()
    {
        var e = Assert.Throws<InvalidOperationException>(() => Services(new() { ["CloudService:Kafka:AllowPlaintext"] = "true" }, ingest: null));
        Assert.Contains("ConnectionStrings:Ingest", e.Message, StringComparison.Ordinal);
    }

    private static ServiceProvider Services(Dictionary<string, string?> settings, string? ingest = "Host=db;Username=storebridge_ingest")
    {
        settings["ConnectionStrings:Ingest"] = ingest;
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        return new ServiceCollection().AddLogging().AddSingleton(TimeProvider.System).AddCloudService(configuration).BuildServiceProvider();
    }
}
