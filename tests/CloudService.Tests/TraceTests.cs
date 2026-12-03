using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using CloudService.Alerts;
using CloudService.Ingest;
using CloudService.Storage;
using EdgeAgent.Sending;
using EdgeAgent.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace CloudService.Tests;

/// <summary>Run alone: a listener hears every span of the cloud's source in the process.</summary>
[CollectionDefinition(nameof(CloudTracingCollection), DisableParallelization = true)]
public sealed class CloudTracingCollection;

/// <summary>
/// The cloud's part of each file's trace (ADR 020): the header checked, a store span continuing the
/// agent's send span, the span kept with each event, and the alert's span continuing its evidence's.
/// The real store and rules on a real PostgreSQL; Kafka is a list of batches.
/// </summary>
[Collection(nameof(CloudTracingCollection))]
public sealed class TraceTests(PostgresFixture postgres) : IDisposable
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 23, 9, 0, 0, TimeSpan.Zero));
    private readonly ConcurrentQueue<Activity> _ended = new();
    private ActivityListener? _listener;
    private long _offset;

    public void Dispose() => _listener?.Dispose();

    private void Listen()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == Tracing.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = _ended.Enqueue,
        };
        ActivitySource.AddActivityListener(_listener);
    }

    private List<Activity> Spans(string name) => [.. _ended.Where(a => a.DisplayName == name)];

    /// <summary>A send span's context, as the agent writes it in the header.</summary>
    private static string SentBy() => $"00-{ActivityTraceId.CreateRandom().ToHexString()}-{ActivitySpanId.CreateRandom().ToHexString()}-01";

    private KafkaMessage Message(string type, string source, string payload, string? traceParent)
    {
        var offset = _offset++;
        return Messages.Raw("STORE-001", OutboxSender.Envelope(
            new OutboxEvent(offset + 1, $"{type}-{offset}", "POS", type, source, payload, Messages.StoredAt), "STORE-001"), offset)
            with { TraceParent = traceParent };
    }

    private KafkaMessage Line(string file, string? trace) => Message("PosLine", file,
        """{"IdempotencyKey":"k","StoreId":"STORE-001","Invoice":"1","Sku":"4087","Description":"TOMATOES","Quantity":1,"UnitPrice":3.27,"OccurredAtUtc":"2026-11-23T07:03:00+00:00","CustomerId":null,"Country":"United Kingdom","SourceFile":"pos.csv","SourceRow":1,"IsCancellation":false}""",
        trace);

    private KafkaMessage Arrival(string file, string? trace, string outcome = "Processed", int quarantined = 0, string? detail = null, string? at = null) =>
        Message(Outbox.FileReceivedType, file,
            $$"""{"StoreId":"STORE-001","Source":"{{file}}","Outcome":"{{outcome}}","Lines":1,"Quarantined":{{quarantined}},"SizeBytes":900,"LastWriteUtc":"{{at ?? "2026-11-23T07:30:00Z"}}","Detail":{{JsonSerializer.Serialize(detail)}}}""",
            trace);

    private KafkaMessage Reading(DateTimeOffset at, string value, string? trace) => Message("SensorReading", "cooler.csv",
        $$"""{"IdempotencyKey":"k","StoreId":"STORE-001","AssetId":"COOLER-01","Metric":"air_temperature_c","Value":{{value}},"OccurredAtUtc":"{{at:O}}","SourceFile":"c.csv","SourceRow":1}""",
        trace);

    private static async Task<Dictionary<string, string?>> StoredTraces(TestDatabase db)
    {
        await using var command = db.Admin.CreateCommand("SELECT key, trace FROM events");
        await using var row = await command.ExecuteReaderAsync(Ct);
        var traces = new Dictionary<string, string?>();
        while (await row.ReadAsync(Ct)) traces[row.GetString(0)] = row.IsDBNull(1) ? null : row.GetString(1);
        return traces;
    }

    private static string Key(KafkaMessage m) => JsonDocument.Parse(m.Value!).RootElement.GetProperty("Key").GetString()!;

    [Theory]
    [InlineData("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")]
    [InlineData("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00")]
    [InlineData("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-03", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")]
    [InlineData("01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null)] // a version this code does not know
    [InlineData("00-00000000000000000000000000000000-b7ad6b7169203331-01", null)] // W3C: an all-zero trace ID is invalid
    [InlineData("00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01", null)]
    [InlineData("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-extra", null)]
    [InlineData("00-0af7651916cd43dd8448eb211c80319g-b7ad6b7169203331-01", null)] // not hex
    [InlineData("'); DROP TABLE events; --'-------------------------------------", null)]
    [InlineData("", null)]
    public void A_header_from_a_store_is_kept_only_if_it_is_a_W3C_traceparent(string header, string? kept) =>
        Assert.Equal(kept, Tracing.TraceParent(Encoding.ASCII.GetBytes(header)));

    [Fact]
    public void A_message_without_the_header_is_outside_any_trace() => Assert.Null(Tracing.TraceParent(null));

    [Fact]
    public async Task The_database_refuses_a_trace_that_is_not_a_traceparent()
    {
        await using var db = await postgres.DatabaseAsync();
        await new EventStore(db.Ingest).StoreAsync([Line("pos.csv", trace: null)], Ct);

        var e = await Assert.ThrowsAsync<PostgresException>(async () =>
        {
            await using var command = db.Admin.CreateCommand("INSERT INTO alerts (store_id, rule, asset_id, evidence_from, raised_at, severity, detail, trace) VALUES ('STORE-001', 'r', 'a', now(), now(), 'info', '{}', 'not a trace')");
            await command.ExecuteNonQueryAsync(Ct);
        });
        Assert.Equal(PostgresErrorCodes.CheckViolation, e.SqlState);
        Assert.Equal(PostgresErrorCodes.CheckViolation, (await Assert.ThrowsAsync<PostgresException>(
            () => new EventStore(db.Ingest).StoreAsync([Line("pos2.csv", trace: "00-0AF7651916CD43DD8448EB211C80319C-B7AD6B7169203331-01")], Ct))).SqlState);
    }

    /// <summary>The whole cloud hop: two files' messages in one batch, each file's events stored under a span of its own, and the alert under its evidence's.</summary>
    [Fact(Timeout = 60_000)]
    public async Task Each_files_events_are_stored_under_a_span_continuing_the_agents_and_the_alert_continues_the_evidences()
    {
        Listen();
        await using var db = await postgres.DatabaseAsync();
        var (badFile, goodFile) = (SentBy(), SentBy());
        KafkaMessage[] batch = [Line("pos_bad.csv", badFile), Arrival("pos_bad.csv", badFile, quarantined: 1),
            Line("pos_good.csv", goodFile), Arrival("pos_good.csv", goodFile), Line("old.csv", trace: null)];
        var source = new Batches(batch);
        using var consumer = new EventConsumer(source, new EventStore(db.Ingest), new AlertRules(db.Ingest, new RuleOptions { CoolerMinutes = 45 }),
            500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        while (!source.Drained || Spans("raise alert").Count == 0) await Task.Delay(10, Ct);
        await consumer.StopAsync(Ct);

        var stores = Spans("store events");
        Assert.Equal(2, stores.Count); // one per file's trace; the message outside any trace makes none
        var stored = await StoredTraces(db);
        foreach (var sent in new[] { badFile, goodFile })
        {
            Assert.True(Tracing.TryParse(sent, out var agent));
            var store = Assert.Single(stores, s => s.TraceId == agent.TraceId);
            // Two messages of this file's; the batch's five stored, the untraced one included.
            Assert.Equal((agent.SpanId, ActivityKind.Consumer, 2, 5), (store.ParentSpanId, store.Kind,
                (int)store.GetTagItem("storebridge.messages")!, (int)store.GetTagItem("storebridge.batch.stored")!));
            Assert.All(batch.Where(m => m.TraceParent == sent), m => Assert.Equal(Tracing.Format(store.Context), stored[Key(m)]));
        }
        Assert.Null(stored[Key(batch[4])]);

        // rows_quarantined for pos_bad.csv: its alert keeps its evidence's trace, and its span continues it.
        var badStore = Assert.Single(stores, s => s.TraceId.ToHexString() == badFile[3..35]);
        await using var command = db.Admin.CreateCommand("SELECT rule, asset_id, trace FROM alerts");
        await using var row = await command.ExecuteReaderAsync(Ct);
        Assert.True(await row.ReadAsync(Ct));
        Assert.Equal((AlertRules.RowsQuarantined, "pos_bad.csv", Tracing.Format(badStore.Context)), (row.GetString(0), row.GetString(1), row.GetString(2)));
        var alert = Assert.Single(Spans("raise alert"));
        Assert.Equal((badStore.TraceId, badStore.SpanId, AlertRules.RowsQuarantined), (alert.TraceId, alert.ParentSpanId, alert.GetTagItem("storebridge.rule")));
    }

    /// <summary>The batch is stored in one transaction for every file in it, so no one file's span is current while it is.</summary>
    [Fact(Timeout = 60_000)]
    public async Task A_batch_is_stored_outside_every_files_span()
    {
        Listen();
        var source = new Batches([Line("a.csv", SentBy()), Line("b.csv", SentBy())]);
        var store = new SeenStore();
        using var consumer = new EventConsumer(source, store, new NoRules(), 500, _time, NullLogger.Instance);

        await consumer.StartAsync(TestContext.Current.CancellationToken);
        while (store.Seen.IsEmpty) await Task.Delay(10, Ct);
        await consumer.StopAsync(Ct);

        Assert.Equal(2, Spans("store events").Count);
        Assert.Null(Assert.Single(store.Seen)); // no span was current while it stored
    }

    /// <summary>Each rule's alert keeps the trace of the event that raised it.</summary>
    [Fact]
    public async Task Every_rules_alert_keeps_the_trace_of_the_event_that_raised_it()
    {
        await using var db = await postgres.DatabaseAsync();
        var day = new DateTimeOffset(2026, 11, 23, 0, 0, 0, TimeSpan.Zero);
        var cold = Enumerable.Range(0, 5).Select(i => Reading(day.AddHours(5).AddMinutes(i), "3.1", SentBy())).ToList();
        var warm = Enumerable.Range(0, 12).Select(i => Reading(day.AddHours(5).AddMinutes(5 + i), "6.4", SentBy())).ToList();
        var refused = Arrival("pos_STORE-001_20261123_0730.csv", SentBy(), outcome: "Rejected", detail: "column 'Price' (for UnitPrice) is not in the header");
        var setAside = Arrival("pos_STORE-001_20261123_0800.csv", SentBy(), quarantined: 2, at: "2026-11-23T08:00:00Z");
        // The 08:30 export never comes: the first event dated at or after 08:45 shows it is late.
        var early = Reading(day.AddHours(8).AddMinutes(44), "3.0", SentBy());
        var late = Reading(day.AddHours(8).AddMinutes(45), "3.0", SentBy());
        var later = Reading(day.AddHours(8).AddMinutes(46), "3.0", SentBy());
        await new EventStore(db.Ingest).StoreAsync([.. cold, .. warm, refused, setAside, later, early, late], Ct);

        var alerts = await new AlertRules(db.Ingest, new RuleOptions { CoolerMinutes = 10, DefrostMaxMinutes = 40, ExportLastSlot = new(8, 30, 0) })
            .RaiseAsync(null, Ct);

        string? TraceOf(string rule, string asset) => Assert.Single(alerts, a => a.Rule == rule && a.AssetId == asset).Trace;
        Assert.Equal(warm[10].TraceParent, TraceOf(AlertRules.CoolerWarm, "COOLER-01")); // the reading at the tenth minute, 05:15
        Assert.Equal(refused.TraceParent, TraceOf(AlertRules.FileNotRead, "pos_STORE-001_20261123_0730.csv"));
        Assert.Equal(setAside.TraceParent, TraceOf(AlertRules.RowsQuarantined, "pos_STORE-001_20261123_0800.csv"));
        Assert.Equal(late.TraceParent, TraceOf(AlertRules.MissingExport, "pos-export"));
    }

    /// <summary>Records the span current when each batch is stored.</summary>
    private sealed class SeenStore : IEventStore
    {
        public ConcurrentQueue<string?> Seen { get; } = new();

        public Task<BatchOutcome> StoreAsync(IReadOnlyList<KafkaMessage> batch, CancellationToken ct)
        {
            Seen.Enqueue(Activity.Current?.Id);
            return Task.FromResult(new BatchOutcome(batch.Count, 0, 0, 0));
        }
    }

    private sealed class NoRules : IAlertRules
    {
        public Task<IReadOnlyList<Alert>> RaiseAsync(IReadOnlyCollection<string>? stores, CancellationToken ct) => Task.FromResult<IReadOnlyList<Alert>>([]);
    }

    /// <summary>Hands out its one batch, then nothing.</summary>
    private sealed class Batches(IReadOnlyList<KafkaMessage> batch) : IMessageSource
    {
        private int _given;

        public bool Drained => Volatile.Read(ref _given) > 0;

        public IReadOnlyList<KafkaMessage> Next(int max, TimeSpan wait, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (Interlocked.Exchange(ref _given, 1) == 0) return batch;
            Thread.Sleep(1);
            return [];
        }

        public void Done(IReadOnlyList<KafkaMessage> done) { }

        public void Close() { }

        public void Dispose() { }
    }
}
