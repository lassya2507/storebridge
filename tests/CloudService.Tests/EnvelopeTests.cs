using System.Text;
using CloudService.Ingest;
using EdgeAgent.Sending;
using EdgeAgent.Storage;

namespace CloudService.Tests;

/// <summary>What the cloud accepts from Kafka. Every message is untrusted.</summary>
public sealed class EnvelopeTests
{
    private const string Store = "STORE-001";
    private const string Key = "6c25ef768c9edd1311f1626b5af06cb0b09d952d57cd2d3080eca4b2cd177e4d";

    /// <summary>A valid envelope as the edge writes it, with one part replaced.</summary>
    private static string Valid(string? storeId = Store, string key = Key, string version = "1", string storedAt = Messages.StoredAt,
        string? data = null) =>
        $$"""{"Version":{{version}},"Key":"{{key}}","StoreId":{{(storeId is null ? "null" : $"\"{storeId}\"")}},"Type":"SensorReading","Connector":"Cooler","Source":"cooler.csv","StoredAt":"{{storedAt}}","Data":{{data ?? Messages.Reading(Store, Key)}}}""";

    private static string? Reason(string? kafkaKey, string value) => EnvelopeReader.Read(kafkaKey is null ? null : Encoding.UTF8.GetBytes(kafkaKey), Encoding.UTF8.GetBytes(value)).Reason;

    [Theory]
    [InlineData("PosLine", "POS", "pos_STORE-001_20261123_0730.csv",
        """{"IdempotencyKey":"k","StoreId":"STORE-001","Invoice":"00132700001","Sku":"4087","Description":"TOMATOES","Quantity":2,"UnitPrice":3.27,"OccurredAtUtc":"2026-11-23T07:03:00+00:00","CustomerId":null,"Country":"United Kingdom","SourceFile":"pos.csv","SourceRow":2}""",
        "2026-11-23T07:03:00+00:00")]
    [InlineData("Shift", "Scheduling", "scheduling-api",
        """{"IdempotencyKey":"k","StoreId":"STORE-001","ShiftId":"SH-1","EmployeeId":"EMP-001002","Role":"manager","StartsAtUtc":"2026-11-23T06:15:00+00:00","EndsAtUtc":"2026-11-23T14:15:00+00:00","Status":"scheduled","UpdatedAtUtc":"2026-11-22T18:00:00+00:00"}""",
        null)]
    [InlineData("DeadLettered", "POS", "pos.csv",
        """{"StoreId":"STORE-001","Key":"k","Type":"PosLine","Bytes":1000123,"Reason":"over the limit"}""",
        null)]
    public void The_edge_agents_own_envelope_is_read_field_for_field(string type, string connector, string source, string payload, string? occurredAt)
    {
        // OutboxSender.Envelope is the code that writes every message the edge sends: the contract.
        var bytes = OutboxSender.Envelope(new OutboxEvent(7, Key, connector, type, source, payload, Messages.StoredAt), Store);

        var (e, reason) = EnvelopeReader.Read(Encoding.UTF8.GetBytes(Store), bytes);

        Assert.Null(reason);
        Assert.Equal((Key, Store, type, connector, source), (e!.Key, e.StoreId, e.Type, e.Connector, e.Source));
        Assert.Equal(DateTimeOffset.Parse(Messages.StoredAt, System.Globalization.CultureInfo.InvariantCulture), e.StoredAt);
        Assert.Equal(occurredAt is null ? null : DateTimeOffset.Parse(occurredAt, System.Globalization.CultureInfo.InvariantCulture), e.OccurredAt);
        Assert.Equal(payload, e.Data);
    }

    /// <summary>
    /// The announcement of a file with no rows, saved by the edge's real outbox and wrapped by its
    /// real sender: what the missing-export rule counts on (ADR 014).
    /// </summary>
    [Fact]
    public void A_files_arrival_as_the_edge_agent_saves_and_sends_it_is_read()
    {
        var state = Directory.CreateTempSubdirectory("storebridge-contract-");
        try
        {
            using var outbox = new Outbox(state.FullName, Store, TimeProvider.System, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
            var entry = new EdgeAgent.FileDrop.LedgerEntry("/drop/pos_STORE-001_20261123_1900.csv", 74,
                new DateTime(2026, 11, 23, 19, 0, 4, DateTimeKind.Utc), "aa11", EdgeAgent.FileDrop.FileOutcome.Processed, "0 lines, 0 quarantined", DateTimeOffset.UtcNow);
            outbox.SaveFileRead("POS", entry, new EdgeAgent.SourceRead<EdgeAgent.Pos.PosLine>(entry.Path, [], [], ResolvedCutOffRow: null));
            var sent = Assert.Single(outbox.Unsent(10));

            var (e, reason) = EnvelopeReader.Read(Encoding.UTF8.GetBytes(Store), OutboxSender.Envelope(sent, Store));

            Assert.Null(reason);
            Assert.Equal((Outbox.FileReceivedType, "POS", "pos_STORE-001_20261123_1900.csv", (DateTimeOffset?)null),
                (e!.Type, e.Connector, e.Source, e.OccurredAt));
            Assert.Contains("\"Lines\":0", e.Data, StringComparison.Ordinal);
        }
        finally
        {
            state.Delete(recursive: true);
        }
    }

    [Fact]
    public void The_envelope_versions_agree() => Assert.Equal(OutboxSender.EnvelopeVersion, EnvelopeReader.Version);

    public static TheoryData<string, string?, string, string> Refused => new()
    {
        { "no Kafka key", null, Valid(), "Kafka key" },
        { "Kafka key not a store ID", "STORE\u0001", Valid(), "Kafka key" },
        { "empty", Store, "", "empty" },
        { "not JSON", Store, "{\"Version\":1,", "not valid JSON" },
        { "not an object", Store, "[1,2]", "not a JSON object" },
        { "no Version", Store, Valid().Replace("\"Version\":1,", "", StringComparison.Ordinal), "no envelope Version" },
        { "a newer Version", Store, Valid(version: "2"), "envelope version 2" },
        { "Version not a number", Store, Valid(version: "\"1\""), "no envelope Version" },
        { "no StoreId", Store, Valid(storeId: null), "StoreId missing" },
        { "StoreId not the Kafka key", Store, Valid(storeId: "STORE-002", data: Messages.Reading("STORE-002", Key)), "differs from the message's Kafka key" },
        { "StoreId with spaces around it", Store, Valid(storeId: " STORE-001"), "StoreId missing" },
        { "Key with a control character", Store, Valid(key: "abc\\u0007"), "Key missing" },
        { "Key too long", Store, Valid(key: new string('a', EnvelopeReader.MaxIdLength + 1)), "Key missing" },
        { "StoredAt with no offset", Store, Valid(storedAt: "2026-11-29T06:22:13.9959660"), "StoredAt" },
        { "Data not an object", Store, Valid(data: "\"text\""), "Data is not a JSON object" },
        { "Data for another store", Store, Valid(data: Messages.Reading("STORE-002", Key)), "Data.StoreId differs" },
        { "OccurredAtUtc with no offset", Store, Valid(data: Messages.Reading(Store, Key).Replace("+00:00", "", StringComparison.Ordinal)), "OccurredAtUtc" },
        { "StoreId twice", Store, Valid().Replace("\"Type\"", "\"StoreId\":\"STORE-002\",\"Type\"", StringComparison.Ordinal), "not valid JSON" },
        { "a property twice inside Data", Store, Valid(data: """{"StoreId":"STORE-001","Value":1,"Value":99}"""), "not valid JSON" },
    };

    [Theory]
    [MemberData(nameof(Refused))]
    public void A_message_that_breaks_the_contract_is_refused_with_its_reason(string why, string? kafkaKey, string value, string expected)
    {
        var reason = Reason(kafkaKey, value);
        Assert.True(reason?.Contains(expected, StringComparison.Ordinal) == true, $"{why}: got \"{reason}\"");
    }

    [Fact]
    public void A_reason_never_quotes_the_messages_content()
    {
        var reason = Reason(Store, """{"Version":1,"Secret":"hunter2-SECRET" oops}""");
        Assert.NotNull(reason);
        Assert.DoesNotContain("SECRET", reason, StringComparison.Ordinal);
    }
}
