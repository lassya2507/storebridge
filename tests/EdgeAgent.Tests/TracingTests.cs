using System.Collections.Concurrent;
using System.Diagnostics;
using EdgeAgent.FileDrop;
using EdgeAgent.Pos;
using EdgeAgent.Scheduling;
using EdgeAgent.Sending;
using EdgeAgent.Storage;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

/// <summary>
/// Run alone: a listener hears every span of the agent's source in the process, so a test running
/// beside these would trace too. Python equivalent: a pytest mark that keeps a test off xdist workers.
/// </summary>
[CollectionDefinition(nameof(TracingCollection), DisableParallelization = true)]
public sealed class TracingCollection;

/// <summary>Records each span of the agent's source as it ends, the way the OpenTelemetry SDK listens.</summary>
internal sealed class SpanRecorder : IDisposable
{
    private readonly ActivityListener _listener;

    public SpanRecorder()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == Tracing.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = Ended.Enqueue,
        };
        ActivitySource.AddActivityListener(_listener);
    }

    public ConcurrentQueue<Activity> Ended { get; } = new();

    public List<Activity> Named(string name) => [.. Ended.Where(a => a.DisplayName == name)];

    public void Dispose() => _listener.Dispose();
}

/// <summary>
/// One trace per file (ADR 020): the read's span is kept with every event of the file, and each
/// message carries a send span that continues it. The real scanner, parser, outbox and sender;
/// Kafka is <see cref="FakePublishers"/>.
/// </summary>
[Collection(nameof(TracingCollection))]
public sealed class TracingTests : IDisposable
{
    private const string Header = "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country";
    private const string Good = "00132700001,4087,TOMATOES ON THE VINE 500G,2,2026-11-23 07:03:00,3.27,,United Kingdom";
    private const string Bad = "00132700002,5012,MILK,one,2026-11-23 07:05:00,1.45,12345,United Kingdom";
    private static readonly TimeSpan Settle = TimeSpan.FromSeconds(10);
    private static readonly TimeZoneInfo London = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");

    private readonly DirectoryInfo _drop = Directory.CreateTempSubdirectory("storebridge-trace-drop-");
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-trace-state-");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 23, 8, 0, 0, TimeSpan.Zero));
    private readonly FakePublishers _kafka = new();
    private readonly Outbox _outbox;

    public TracingTests() => _outbox = new Outbox(_state.FullName, "STORE-001", _time, new ListLogger<Outbox>());

    public void Dispose()
    {
        _outbox.Dispose();
        _drop.Delete(recursive: true);
        _state.Delete(recursive: true);
    }

    private FileDropConnector<PosLine> Connector(PosColumnMap? columns = null) => new(
        "POS", new DropFolderScanner(_drop.FullName, "*.csv", 10_000_000, Settle, TimeSpan.FromSeconds(100), _time),
        new OutboxFileStore<PosLine>(_outbox, "POS"),
        (csv, file) => PosCsvParser.Parse(csv, columns ?? new PosColumnMap(), "STORE-001", file, London),
        "STORE-001", _time, new ListLogger<FileDropConnector<PosLine>>());

    private void Read(FileDropConnector<PosLine> connector)
    {
        connector.Poll();
        _time.Advance(Settle);
        connector.Poll();
    }

    private void Drop(string name, params string[] lines) => File.WriteAllText(Path.Combine(_drop.FullName, name), string.Join("\n", lines) + "\n");

    /// <summary>Moves the clock a second at a time until the outbox has sent everything.</summary>
    private async Task DriveUntilSent()
    {
        for (var step = 0; step < 1000 && _outbox.Pending() > 0; step++)
        {
            await Task.Delay(2, TestContext.Current.CancellationToken);
            _time.Advance(TimeSpan.FromSeconds(1));
        }
    }

    private static Activity Span(SpanRecorder spans, string name, string file) =>
        Assert.Single(spans.Named(name), s => (string?)s.GetTagItem("storebridge.file") == file);

    [Fact]
    public void Reading_a_file_starts_its_trace_and_every_event_of_the_file_keeps_it()
    {
        using var spans = new SpanRecorder();
        Drop("pos_0730.csv", Header, Good, Bad);
        Drop("pos_0800.csv", Header, Good.Replace("00132700001", "00132700003", StringComparison.Ordinal));

        Read(Connector());

        var first = Span(spans, "read file", "pos_0730.csv");
        var second = Span(spans, "read file", "pos_0800.csv");
        Assert.Equal((default, "POS", "Processed", 1, 1), (first.ParentSpanId, first.GetTagItem("storebridge.connector"),
            first.GetTagItem("storebridge.outcome"), first.GetTagItem("storebridge.records"), first.GetTagItem("storebridge.quarantined")));
        Assert.NotEqual(first.TraceId, second.TraceId); // a trace of its own for each file
        Assert.Equal(ActivityStatusCode.Unset, first.Status);

        var stored = OutboxDb.Traces(_state.FullName);
        Assert.Equal(["PosLine", "Quarantined", "FileReceived", "PosLine", "FileReceived"], stored.Select(e => e.Type));
        Assert.All(stored.Take(3), e => Assert.Equal(first.Id, e.Trace));
        Assert.All(stored.Skip(3), e => Assert.Equal(second.Id, e.Trace));
    }

    [Fact]
    public void A_file_refused_whole_is_an_error_in_its_span_and_its_arrival_event_keeps_the_trace()
    {
        using var spans = new SpanRecorder();
        Drop("pos_0730.csv", Header.Replace(",Price,", ",UnitPrice,", StringComparison.Ordinal), Good);

        Read(Connector());

        var span = Span(spans, "read file", "pos_0730.csv");
        Assert.Equal(("Rejected", ActivityStatusCode.Error), (span.GetTagItem("storebridge.outcome"), span.Status));
        Assert.Contains("'Price'", span.StatusDescription, StringComparison.Ordinal); // which column, never a row
        var arrival = Assert.Single(OutboxDb.Traces(_state.FullName));
        Assert.Equal(("FileReceived", span.Id), (arrival.Type, arrival.Trace));
    }

    [Fact]
    public void With_nothing_listening_no_span_is_made_and_no_trace_is_stored()
    {
        Drop("pos_0730.csv", Header, Good);

        Read(Connector());

        Assert.All(OutboxDb.Traces(_state.FullName), e => Assert.Null(e.Trace));
    }

    [Fact]
    public async Task Each_message_carries_a_send_span_that_continues_its_files_trace()
    {
        using var spans = new SpanRecorder();
        Drop("pos_0730.csv", Header, Good, Bad);
        Drop("pos_0800.csv", Header, Good.Replace("00132700001", "00132700003", StringComparison.Ordinal));
        Read(Connector());
        var reads = spans.Named("read file").ToDictionary(s => (string)s.GetTagItem("storebridge.file")!);

        using var sender = new OutboxSender(_outbox, _kafka.New, batchSize: 2, "STORE-001", _time, new ListLogger<OutboxSender>(),
            statusEvery: TimeSpan.FromSeconds(60));
        await sender.StartAsync(CancellationToken.None);
        await DriveUntilSent();
        await sender.StopAsync(CancellationToken.None);
        Assert.Equal(0, _outbox.Pending());

        // Five events in batches of two: pos_0730.csv's three cross two batches, so two send spans.
        var sends = spans.Named("send to Kafka");
        Assert.Equal([("pos_0730.csv", 2), ("pos_0730.csv", 1), ("pos_0800.csv", 1), ("pos_0800.csv", 1)],
            sends.Select(s => ((string)s.GetTagItem("storebridge.file")!, (int)s.GetTagItem("storebridge.events")!)));
        foreach (var send in sends)
        {
            var read = reads[(string)send.GetTagItem("storebridge.file")!];
            Assert.Equal((read.TraceId, read.SpanId, ActivityKind.Producer), (send.TraceId, send.ParentSpanId, send.Kind));
            Assert.Equal(send.GetTagItem("storebridge.events"), send.GetTagItem("storebridge.acknowledged"));
        }

        // Each message's header is the span that sent it; the agent's status, read from no file, has none.
        foreach (var (type, key, trace) in OutboxDb.Traces(_state.FullName))
        {
            var header = _kafka.TraceParents[key];
            Assert.Contains(sends, s => s.Id == header && Tracing.TryParse(trace, out var read) && read.SpanId == s.ParentSpanId);
        }
        Assert.All(_kafka.TraceParents.Where(m => m.Key.StartsWith("agent-status-", StringComparison.Ordinal)), m => Assert.Null(m.Value));
        Assert.All(_kafka.CurrentSpans.Values, Assert.Null); // the batch is sent outside every file's span: none is current
    }

    [Fact]
    public async Task A_batch_Kafka_did_not_acknowledge_is_an_error_in_its_send_span_and_the_retry_has_its_own()
    {
        using var spans = new SpanRecorder();
        Drop("pos_0730.csv", Header, Good);
        Read(Connector());
        _kafka.Answer = n => n == 1 ? Task.FromException(new PublishException("Local_MsgTimedOut: Local: Message timed out", fatal: false)) : null;

        using var sender = new OutboxSender(_outbox, _kafka.New, batchSize: 10, "STORE-001", _time, new ListLogger<OutboxSender>());
        await sender.StartAsync(CancellationToken.None);
        await DriveUntilSent();
        await sender.StopAsync(CancellationToken.None);

        var sends = spans.Named("send to Kafka");
        Assert.Equal(2, sends.Count);
        Assert.Equal((ActivityStatusCode.Error, 1), (sends[0].Status, (int)sends[0].GetTagItem("storebridge.acknowledged")!));
        Assert.Contains("Local_MsgTimedOut", sends[0].StatusDescription, StringComparison.Ordinal);
        // The retry holds only the event not acknowledged: its file's arrival event went the first time.
        Assert.Equal((ActivityStatusCode.Unset, 1, 1), (sends[1].Status, (int)sends[1].GetTagItem("storebridge.events")!,
            (int)sends[1].GetTagItem("storebridge.acknowledged")!));
        Assert.Equal(sends[0].TraceId, sends[1].TraceId); // the retry continues the same file's trace
    }

    [Fact]
    public async Task A_page_of_shifts_starts_a_trace_its_shifts_keep_and_a_quiet_poll_makes_none()
    {
        using var spans = new SpanRecorder();
        using var api = new FakeSchedulingApi();
        api.Shifts.Add(FakeSchedulingApi.Shift(1, "2026-11-23T07:00:00Z"));
        var options = new SchedulingApiOptions { PageSize = 10, PollEverySeconds = 300, LookbackSeconds = 0 };
        var connector = new SchedulingConnector(() => new HttpClient(api, disposeHandler: false) { BaseAddress = new Uri("https://scheduling.test/") },
            new OutboxSyncStore<Shift>(_outbox, "Scheduling"), options, "STORE-001", _time, new ListLogger<SchedulingConnector>());

        await connector.PollAsync(TestContext.Current.CancellationToken);
        _time.Advance(TimeSpan.FromSeconds(300));
        await connector.PollAsync(TestContext.Current.CancellationToken); // nothing new: no span

        var page = Assert.Single(spans.Named("read API page"));
        Assert.Equal(("Scheduling", 1, ActivityKind.Client), (page.GetTagItem("storebridge.connector"), page.GetTagItem("storebridge.records"), page.Kind));
        Assert.Equal(page.Id, Assert.Single(OutboxDb.Traces(_state.FullName)).Trace);
    }
}
