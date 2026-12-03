using Confluent.Kafka;
using EdgeAgent.FileDrop;
using EdgeAgent.Sending;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace EdgeAgent.Tests;

/// <summary>The registration Program.cs uses, fed settings in memory.</summary>
public sealed class KafkaSetupTests : IDisposable
{
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-state-");

    public void Dispose() => _state.Delete(recursive: true);

    /// <param name="kafka">Keys under <c>EdgeAgent:Kafka:</c>; none leaves Kafka off.</param>
    private ServiceProvider Build(params (string Key, string? Value)[] kafka)
    {
        var settings = new Dictionary<string, string?>
        {
            ["EdgeAgent:StoreId"] = "STORE-001",
            ["EdgeAgent:StoreTimeZone"] = "Europe/London",
            ["EdgeAgent:StateFolder"] = _state.FullName,
            ["EdgeAgent:PosDrop:Enabled"] = "false",
            ["EdgeAgent:CoolerDrop:Enabled"] = "false",
        };
        foreach (var (key, value) in kafka) settings[$"EdgeAgent:Kafka:{key}"] = value;

        return new ServiceCollection()
            .AddLogging()
            .AddSingleton(TimeProvider.System)
            .AddEdgeAgent(new ConfigurationBuilder().AddInMemoryCollection(settings).Build())
            .BuildServiceProvider();
    }

    private static readonly (string, string?)[] LocalBroker =
        [("Enabled", "true"), ("BootstrapServers", "127.0.0.1:9"), ("AllowPlaintext", "true")];

    [Fact]
    public void Kafka_is_off_unless_enabled_and_then_nothing_is_sent()
    {
        using var services = Build();

        Assert.Empty(services.GetServices<IHostedService>());
    }

    /// <summary>Building the sender builds a real producer, so librdkafka's native library has loaded on this machine.</summary>
    [Fact]
    public void Enabled_with_valid_settings_the_sender_is_built()
    {
        using var services = Build(LocalBroker);

        Assert.IsType<OutboxSender>(Assert.Single(services.GetServices<IHostedService>()));
    }

    [Theory]
    [InlineData("AllowPlaintext", "false", "set SaslUsername and SaslPassword for TLS")]
    [InlineData("BootstrapServers", "", "BootstrapServers")]
    [InlineData("BatchSize", "0", "BatchSize")]
    public void A_bad_setting_stops_startup_with_a_clear_message(string key, string value, string message)
    {
        using var services = Build([.. LocalBroker, (key, value)]);

        var error = Assert.Throws<OptionsValidationException>(() => services.GetServices<IHostedService>().ToList());
        Assert.Contains(message, error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void The_producer_never_writes_twice_waits_for_every_copy_and_uses_tls_unless_told_otherwise()
    {
        var store = KafkaSetup.ProducerSettings(new KafkaOptions
        {
            BootstrapServers = "example.servicebus.windows.net:9093", SaslUsername = "$ConnectionString", SaslPassword = "test-only-not-a-secret",
        }, "STORE-001");
        var local = KafkaSetup.ProducerSettings(new KafkaOptions { BootstrapServers = "kafka:19092", AllowPlaintext = true }, "STORE-001");

        Assert.All([store, local], p => Assert.Equal((true, Acks.All, OutboxSender.MaxMessageBytes), (p.EnableIdempotence, p.Acks, p.MessageMaxBytes)));
        Assert.Equal((SecurityProtocol.SaslSsl, SaslMechanism.Plain, "$ConnectionString"), (store.SecurityProtocol, store.SaslMechanism, store.SaslUsername));
        Assert.Equal(SecurityProtocol.Plaintext, local.SecurityProtocol);
        Assert.Null(local.SaslPassword);
    }

    /// <summary>Microsoft's values for Event Hubs' Kafka endpoint, on every broker (ADR 019).</summary>
    [Fact]
    public void The_producer_keeps_its_connection_alive_and_gives_the_broker_its_ack_timeout()
    {
        var p = KafkaSetup.ProducerSettings(new KafkaOptions
        {
            BootstrapServers = "example.servicebus.windows.net:9093", SaslUsername = "$ConnectionString", SaslPassword = "test-only-not-a-secret",
            AckTimeoutSeconds = 60,
        }, "STORE-001");

        Assert.True(p.SocketKeepaliveEnable);  // Azure closes a connection idle for 240 s
        Assert.Equal(180_000, p.MetadataMaxAgeMs); // must be under 240 s
        // One wait, told to both ends: the client gives up when the broker would. Event Hubs needs over 20 s.
        Assert.Equal((60_000, 60_000), (p.MessageTimeoutMs, p.RequestTimeoutMs));
    }
}
