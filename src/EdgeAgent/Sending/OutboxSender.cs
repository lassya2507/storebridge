using System.Buffers;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using EdgeAgent.Storage;

namespace EdgeAgent.Sending;

/// <summary>Where the sender's messages go: Kafka, or a fake in tests. Python equivalent: a <c>typing.Protocol</c>.</summary>
public interface IEventPublisher : IDisposable
{
    /// <summary>Completes once the broker has acknowledged the message; throws <see cref="PublishException"/> if it did not.</summary>
    /// <param name="traceParent">The span sending it, sent as the message's <c>traceparent</c> header (ADR 020); null sends no header.</param>
    Task PublishAsync(string key, byte[] value, string? traceParent = null);
}

/// <summary>The broker did not acknowledge a message. The event stays unsent and is tried again.</summary>
public sealed class PublishException(string message, bool fatal, Exception? inner = null) : Exception(message, inner)
{
    /// <summary>The publisher cannot be used again; the sender makes a new one.</summary>
    public bool Fatal { get; } = fatal;
}

/// <summary>
/// Sends the outbox to Kafka: the oldest unsent events first, a batch at a time, each marked sent
/// only once Kafka has acknowledged it. It runs beside the Worker, so a slow or absent Kafka never
/// holds up reading the store's feeds.
/// </summary>
/// <remarks>
/// At least once: a crash between Kafka's acknowledgement and the mark sends that event again, and
/// the cloud drops the repeat by its key. Only the agent's own checks dead-letter an event (too big
/// for one message, a stored payload that is not JSON). An error from Kafka is never blamed on one
/// event, because it can be about the whole batch: nothing is marked, and the batch is tried again
/// after a pause that doubles with each failure.
/// </remarks>
public sealed class OutboxSender : BackgroundService
{
    /// <summary>The most bytes in one message, key and value: librdkafka's default, set explicitly. Event Hubs Standard takes 1 MB.</summary>
    public const int MaxMessageBytes = 1_000_000;

    /// <summary>The envelope's version. A change its readers must know about is a new version.</summary>
    public const int EnvelopeVersion = 1;

    private static readonly TimeSpan Idle = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan StopGrace = TimeSpan.FromSeconds(5);

    /// <summary>How long a status waits for Kafka's answer: a link that has just died must not hold up the backlog or a stop.</summary>
    public static readonly TimeSpan StatusWait = TimeSpan.FromSeconds(5);

    private readonly Outbox _outbox;
    private readonly Func<IEventPublisher> _newPublisher;
    private readonly int _batchSize;
    private readonly string _storeId;
    private readonly int _keyBytes;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;
    private readonly TimeSpan? _statusEvery;
    private readonly string? _timeZone;
    private DateTimeOffset _nextStatus = DateTimeOffset.MinValue;
    private IEventPublisher _publisher;

    /// <param name="newPublisher">Makes a publisher: one now, and a new one after a fatal error.</param>
    /// <param name="storeId">Every message's key, so one store's events stay in order on one partition.</param>
    /// <param name="statusEvery">How often to send <see cref="AgentStatus"/>; null sends none.</param>
    /// <param name="timeZone">The store's time zone, said in each status.</param>
    public OutboxSender(Outbox outbox, Func<IEventPublisher> newPublisher, int batchSize, string storeId, TimeProvider time, ILogger logger,
        TimeSpan? statusEvery = null, string? timeZone = null)
    {
        _statusEvery = statusEvery;
        _timeZone = timeZone;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        _newPublisher = newPublisher ?? throw new ArgumentNullException(nameof(newPublisher));
        _batchSize = batchSize;
        _storeId = storeId;
        _keyBytes = Encoding.UTF8.GetByteCount(storeId);
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        // Made now, so a setting Kafka's client refuses stops the agent at startup.
        _publisher = newPublisher();
    }

    /// <summary>
    /// One event's message: the outbox row as one JSON object, with the store and the envelope's
    /// version. PascalCase like the stored events, so a C# consumer reads it with default settings.
    /// </summary>
    /// <exception cref="JsonException">The stored payload is not valid JSON.</exception>
    public static byte[] Envelope(OutboxEvent e, string storeId)
    {
        ArgumentNullException.ThrowIfNull(e);
        var buffer = new ArrayBufferWriter<byte>(e.Payload.Length + 512);
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            json.WriteNumber("Version", EnvelopeVersion);
            json.WriteString("Key", e.Key);
            json.WriteString("StoreId", storeId);
            json.WriteString("Type", e.Type);
            json.WriteString("Connector", e.Connector);
            json.WriteString("Source", e.Source);
            json.WriteString("StoredAt", e.StoredAt);
            json.WritePropertyName("Data");
            json.WriteRawValue(e.Payload); // validated: a payload that is not JSON throws
            json.WriteEndObject();
        }
        return buffer.WrittenSpan.ToArray();
    }

    public override void Dispose()
    {
        _publisher.Dispose();
        base.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var failures = 0;
        var failingSince = DateTimeOffset.MinValue;
        while (!stoppingToken.IsCancellationRequested)
        {
            var pause = Idle;
            try
            {
                var batch = _outbox.Unsent(_batchSize);
                if (batch.Count > 0)
                {
                    var (sent, dead, failed, error) = await SendAsync(batch, stoppingToken).ConfigureAwait(false);
                    _outbox.RecordBatch(sent, dead);
                    foreach (var letter in dead)
                    {
                        _logger.LogError("Kafka: event {Seq} ({Type} from {Connector}) dead-lettered: {Reason}; it stays in the outbox",
                            letter.Event.Seq, letter.Event.Type, letter.Event.Connector, letter.Reason);
                    }
                    if (stoppingToken.IsCancellationRequested)
                    {
                        _logger.LogInformation("Kafka: stopping; {Waiting} events waiting, sent after the restart", _outbox.Pending());
                    }
                    else if (failed == 0)
                    {
                        if (failures > 0)
                        {
                            _logger.LogInformation("Kafka: sending again after {Failures} failed tries over {Seconds:0} s", failures, (_time.GetUtcNow() - failingSince).TotalSeconds);
                        }
                        failures = 0;
                        _logger.LogInformation("Kafka: {Sent} events sent, {Waiting} waiting", sent.Count, _outbox.Pending());
                        pause = batch.Count == _batchSize ? TimeSpan.Zero : Idle; // a full batch: more are waiting
                    }
                    else
                    {
                        failingSince = failures++ == 0 ? _time.GetUtcNow() : failingSince;
                        pause = Pause(failures);
                        _logger.LogWarning("Kafka: {Failed} of {Count} events not acknowledged ({Error}); {Waiting} waiting, safe in the outbox; trying again in {Seconds:0.#} s",
                            failed, batch.Count, error, _outbox.Pending(), pause.TotalSeconds);
                    }
                }
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                // The outbox itself failed (a full disk, say). Nothing was marked, so nothing is lost.
                failingSince = failures++ == 0 ? _time.GetUtcNow() : failingSince;
                pause = Pause(failures);
                _logger.LogError(e, "Kafka: sending stopped ({Error}); trying again in {Seconds:0.#} s", e.GetType().Name, pause.TotalSeconds);
            }

            // The status, only while Kafka is answering: during an outage the cloud hears nothing, which
            // is the truth, and a status would only wait out its timeout in front of the backlog.
            if (_statusEvery is { } every && failures == 0 && !stoppingToken.IsCancellationRequested && _time.GetUtcNow() >= _nextStatus)
            {
                await SendStatusAsync(every, stoppingToken).ConfigureAwait(false);
                _nextStatus = _time.GetUtcNow() + every;
            }

            try
            {
                await Task.Delay(pause, _time, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    /// <summary>Sends one batch and waits for every answer. Returns what was acknowledged, what can never be sent, and how many were not acknowledged.</summary>
    private async Task<(List<long> Sent, List<DeadLetter> Dead, int Failed, string? Error)> SendAsync(
        IReadOnlyList<OutboxEvent> batch, CancellationToken stoppingToken)
    {
        var spans = SendSpans(batch);
        try
        {
            var result = await SendAsync(batch, spans, stoppingToken).ConfigureAwait(false);
            Describe(spans, batch, result.Sent, result.Dead, result.Error);
            return result;
        }
        finally
        {
            foreach (var span in spans.Values)
            {
                span.Dispose();
            }
        }
    }

    /// <summary>
    /// One span for each file's trace in the batch, a child of the read that stored its events
    /// (ADR 020): this hop, from the outbox to Kafka's acknowledgement. A file whose events fill more
    /// than one batch gets one per batch. Started with an explicit parent, then the current span is
    /// put back, so nothing else is counted as part of a send.
    /// </summary>
    private static Dictionary<string, Activity> SendSpans(IReadOnlyList<OutboxEvent> batch)
    {
        var spans = new Dictionary<string, Activity>(StringComparer.Ordinal);
        var current = Activity.Current;
        foreach (var e in batch)
        {
            if (e.Trace is { } trace && !spans.ContainsKey(trace) && Tracing.TryParse(trace, out var read)
                && Tracing.Source.StartActivity("send to Kafka", ActivityKind.Producer, read) is { } span)
            {
                spans[trace] = span.SetTag("messaging.system", "kafka").SetTag("storebridge.connector", e.Connector)
                    .SetTag("storebridge.file", e.Source);
            }
        }
        Activity.Current = current;
        return spans;
    }

    /// <summary>What each send span says: its events, how many Kafka acknowledged; anything less is an error.</summary>
    private static void Describe(Dictionary<string, Activity> spans, IReadOnlyList<OutboxEvent> batch, List<long> sent, List<DeadLetter> dead, string? error)
    {
        if (spans.Count == 0)
        {
            return;
        }
        var acknowledged = sent.ToHashSet();
        var deadSeq = dead.Select(d => d.Event.Seq).ToHashSet();
        foreach (var group in batch.Where(e => e.Trace is not null && spans.ContainsKey(e.Trace)).GroupBy(e => e.Trace!))
        {
            var (events, ok, gaveUp) = (group.Count(), group.Count(e => acknowledged.Contains(e.Seq)), group.Count(e => deadSeq.Contains(e.Seq)));
            var span = spans[group.Key].SetTag("storebridge.events", events).SetTag("storebridge.acknowledged", ok)
                .SetTag("storebridge.dead_lettered", gaveUp);
            if (ok < events)
            {
                span.SetStatus(ActivityStatusCode.Error, gaveUp > 0 ? $"{gaveUp} dead-lettered" : $"not acknowledged: {error ?? "stopping"}");
            }
        }
    }

    private async Task<(List<long> Sent, List<DeadLetter> Dead, int Failed, string? Error)> SendAsync(
        IReadOnlyList<OutboxEvent> batch, Dictionary<string, Activity> spans, CancellationToken stoppingToken)
    {
        var dead = new List<DeadLetter>();
        var sends = new List<(OutboxEvent Event, Task<Exception?> Outcome)>(batch.Count);
        foreach (var e in batch)
        {
            byte[] message;
            try
            {
                message = Envelope(e, _storeId);
            }
            catch (Exception ex) when (ex is JsonException or ArgumentException)
            {
                dead.Add(new DeadLetter(e, "its stored payload is not valid JSON", Encoding.UTF8.GetByteCount(e.Payload)));
                continue;
            }
            if (message.Length + _keyBytes > MaxMessageBytes)
            {
                dead.Add(new DeadLetter(e, $"{message.Length:N0} bytes, over the {MaxMessageBytes:N0}-byte limit of one message", message.Length));
                continue;
            }
            // The send span's context travels with the message; without one, the read's, so the cloud still joins the file's trace.
            var traceParent = e.Trace is { } t && spans.TryGetValue(t, out var span) ? span.Id : e.Trace;
            sends.Add((e, Outcome(() => _publisher.PublishAsync(_storeId, message, traceParent))));
        }

        // Python equivalent: asyncio.gather(*sends). No send throws: each outcome is null or the error.
        var all = Task.WhenAll(sends.Select(s => s.Outcome));
        try
        {
            await all.WaitAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Stopping: a moment for the batch in flight, so what Kafka has acknowledged is marked and not sent again.
            await Task.WhenAny(all, Task.Delay(StopGrace, _time, CancellationToken.None)).ConfigureAwait(false);
        }

        var sent = new List<long>(sends.Count);
        var (failed, fatal) = (0, false);
        string? error = null;
        foreach (var (e, outcome) in sends)
        {
            if (outcome.IsCompleted && outcome.Result is null)
            {
                sent.Add(e.Seq);
                continue;
            }
            failed++; // not acknowledged, or still in flight when the agent stopped: either way it stays unsent
            if (outcome.IsCompleted)
            {
                error ??= outcome.Result!.Message;
                fatal |= outcome.Result is PublishException { Fatal: true };
            }
        }

        if (fatal)
        {
            _logger.LogError("Kafka: the producer failed for good ({Error}); starting a new one", error);
            var broken = _publisher;
            _publisher = _newPublisher();
            broken.Dispose();
        }
        return (sent, dead, failed, error);
    }

    /// <summary>Sends <see cref="AgentStatus"/>, waiting at most <see cref="StatusWait"/>; a status Kafka did not take is not tried again.</summary>
    private async Task SendStatusAsync(TimeSpan every, CancellationToken stoppingToken)
    {
        byte[] message;
        try
        {
            message = AgentStatus.Message(_storeId, _outbox.Waiting(), _time.GetUtcNow(), (int)every.TotalSeconds, _timeZone);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            _logger.LogWarning("Kafka: no status this time ({Error})", e.GetType().Name);
            return;
        }
        var publish = Outcome(() => _publisher.PublishAsync(_storeId, message));
        var waited = Task.Delay(StatusWait, _time, stoppingToken);
        if (await Task.WhenAny(publish, waited).ConfigureAwait(false) == publish && publish.Result is { } error)
        {
            _logger.LogInformation("Kafka: status not taken ({Error}); the next one follows", error.Message);
        }
    }

    /// <summary>A send as a task that never throws: null once acknowledged, otherwise what went wrong.</summary>
    private static async Task<Exception?> Outcome(Func<Task> send)
    {
        try
        {
            await send().ConfigureAwait(false);
            return null;
        }
        catch (Exception e)
        {
            return e;
        }
    }

    /// <summary>
    /// 1 s after the first failure, doubling to a minute, each between half and all of that at random:
    /// stores that lose the cloud together do not all come back in the same second.
    /// Python: <c>random.uniform(d / 2, d)</c>.
    /// </summary>
    private static TimeSpan Pause(int failures)
    {
        var ceiling = Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), LongestPause.TotalSeconds);
        return TimeSpan.FromSeconds(ceiling * (0.5 + (Random.Shared.NextDouble() / 2)));
    }
}
