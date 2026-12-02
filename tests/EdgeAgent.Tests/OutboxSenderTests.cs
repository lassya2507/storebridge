using System.Text.Json;
using EdgeAgent.FileDrop;
using EdgeAgent.Pos;
using EdgeAgent.Sending;
using EdgeAgent.Storage;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Time.Testing;

namespace EdgeAgent.Tests;

/// <summary>The real sender on a real outbox, Kafka played by <see cref="FakePublishers"/>. Its pauses run on a fake clock.</summary>
public sealed class OutboxSenderTests : IDisposable
{
    private readonly DirectoryInfo _state = Directory.CreateTempSubdirectory("storebridge-sender-");
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 28, 9, 0, 0, TimeSpan.Zero));
    private readonly ListLogger<OutboxSender> _logger = new();
    private readonly FakePublishers _kafka = new();
    private readonly Outbox _outbox;

    public OutboxSenderTests() => _outbox = new Outbox(_state.FullName, "STORE-001", _time, new ListLogger<Outbox>());

    public void Dispose()
    {
        _outbox.Dispose();
        _state.Delete(recursive: true);
    }

    private OutboxSender Sender(int batchSize = 500, TimeSpan? statusEvery = null) =>
        new(_outbox, _kafka.New, batchSize, "STORE-001", _time, _logger, statusEvery, "Europe/London");

    private List<JsonElement> Statuses() =>
        [.. _kafka.Acknowledged.Where(m => m.Message.GetProperty("Type").GetString() == AgentStatus.Type).Select(m => m.Message)];

    private static PosLine Line(string invoice) => new(
        $"key-{invoice}", "STORE-001", invoice, "4087", "TOMATOES", 1, 3.27m,
        new DateTimeOffset(2026, 11, 23, 7, 3, 0, TimeSpan.Zero), null, "United Kingdom", "pos_0730.csv", 1);

    private void Store(params PosLine[] lines) => _outbox.SaveFileRead("POS",
        new LedgerEntry("/drop/pos_0730.csv", 512, new DateTime(2026, 11, 23, 7, 30, 5, DateTimeKind.Utc), "aa11", FileOutcome.Processed, null, _time.GetUtcNow()),
        new SourceRead<PosLine>("/drop/pos_0730.csv", lines, [], ResolvedCutOffRow: null));

    private List<string?> Sent(string type = "PosLine") =>
        [.. _kafka.Acknowledged.Where(m => m.Message.GetProperty("Type").GetString() == type).Select(m => m.Message.GetProperty("Key").GetString())];

    /// <summary>Waits without moving the clock, so a sender in a pause stays there.</summary>
    private static async Task Until(Func<bool> done)
    {
        for (var waited = 0; waited < 5000 && !done(); waited += 5) await Task.Delay(5);
        Assert.True(done(), "timed out");
    }

    /// <summary>Moves the clock a second at a time until the condition holds.</summary>
    private async Task Drive(Func<bool> done)
    {
        for (var step = 0; step < 1000 && !done(); step++)
        {
            await Task.Delay(2);
            _time.Advance(TimeSpan.FromSeconds(1));
        }
        Assert.True(done(), "the sender did not get there");
    }

    [Fact]
    public async Task Every_event_is_sent_oldest_first_keyed_by_its_store_in_an_envelope_and_marked_sent()
    {
        Store(Line("A1"), Line("A2"), Line("A3"));
        var storedAt = _outbox.Unsent(1)[0].StoredAt;
        _time.Advance(TimeSpan.FromHours(1)); // sent an hour after it was stored: a repeat must carry the same time
        using var sender = Sender(batchSize: 2);

        await sender.StartAsync(CancellationToken.None);
        await Drive(() => _outbox.Pending() == 0);
        await sender.StopAsync(CancellationToken.None);

        Assert.Equal(["key-A1", "key-A2", "key-A3"], Sent());
        Assert.All(_kafka.Acknowledged, m => Assert.Equal("STORE-001", m.Key)); // one store, one partition, in order
        var first = _kafka.Acknowledged.First().Message;
        Assert.Equal((OutboxSender.EnvelopeVersion, "STORE-001", "PosLine", "POS", "pos_0730.csv", storedAt),
            (first.GetProperty("Version").GetInt32(), first.GetProperty("StoreId").GetString(), first.GetProperty("Type").GetString(),
             first.GetProperty("Connector").GetString(), first.GetProperty("Source").GetString(), first.GetProperty("StoredAt").GetString()));
        Assert.Equal("A1", first.GetProperty("Data").GetProperty("Invoice").GetString()); // the stored event itself, not a string of it
    }

    [Fact]
    public async Task What_Kafka_did_not_acknowledge_stays_unsent_and_goes_on_a_later_try()
    {
        Store(Line("A1"), Line("A2"));
        _kafka.Answer = n => n == 1 ? Task.FromException(new PublishException("Local_MsgTimedOut: Local: Message timed out", fatal: false)) : null;
        using var sender = Sender();

        await sender.StartAsync(CancellationToken.None);
        await Until(() => _logger.Entries.Any(e => e.Contains("not acknowledged", StringComparison.Ordinal)));
        var duringThePause = _outbox.Unsent(10).Select(e => e.Key).ToList();
        await Drive(() => _outbox.Pending() == 0);
        await sender.StopAsync(CancellationToken.None);

        Assert.Equal(["key-A1"], duringThePause); // A2 was acknowledged and marked; A1 was not
        Assert.Equal(["key-A2", "key-A1"], Sent());
        Assert.Single(_logger.Entries, e => e.Contains("1 of 3 events not acknowledged (Local_MsgTimedOut", StringComparison.Ordinal)); // A1, A2, the file's FileReceived
        Assert.Contains(_logger.Entries, e => e.Contains("sending again after 1 failed tries", StringComparison.Ordinal));
    }

    [Fact]
    public async Task An_event_too_big_for_one_message_is_dead_lettered_and_the_rest_still_go()
    {
        Store(Line("A1"), Line("A2") with { Description = new string('x', OutboxSender.MaxMessageBytes) }, Line("A3"));
        using var sender = Sender();

        await sender.StartAsync(CancellationToken.None);
        await Drive(() => _outbox.Pending() == 0);
        await sender.StopAsync(CancellationToken.None);

        Assert.Equal(["key-A1", "key-A3"], Sent());
        Assert.Equal(4, _kafka.Sends); // A1, A3, the file's FileReceived and the notice: the big one never left
        var notice = Assert.Single(_kafka.Acknowledged, m => m.Message.GetProperty("Type").GetString() == Outbox.DeadLetteredType).Message.GetProperty("Data");
        Assert.Equal("key-A2", notice.GetProperty("Key").GetString());
        Assert.InRange(notice.GetProperty("Bytes").GetInt32(), OutboxSender.MaxMessageBytes + 1, int.MaxValue);
        Assert.Single(_logger.Entries, e => e.Contains("dead-lettered", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_stored_payload_that_is_not_json_is_dead_lettered_not_sent()
    {
        Store(Line("A1"), Line("A2"));
        using (var db = new SqliteConnection($"Data Source={Path.Combine(_state.FullName, Outbox.FileName)};Pooling=False"))
        {
            db.Open();
            using var damage = db.CreateCommand();
            // Damage on the disk never asks the outbox's triggers (schema step 3), so this goes around them too.
            damage.CommandText = "DROP TRIGGER events_fixed; UPDATE events SET payload = '{\"Invoice\": \"A1\"' WHERE key = 'key-A1'"; // cut short
            damage.ExecuteNonQuery();
        }
        using var sender = Sender();

        await sender.StartAsync(CancellationToken.None);
        await Drive(() => _outbox.Pending() == 0);
        await sender.StopAsync(CancellationToken.None);

        Assert.Equal(["key-A2"], Sent());
        var notice = Assert.Single(_kafka.Acknowledged, m => m.Message.GetProperty("Type").GetString() == Outbox.DeadLetteredType).Message.GetProperty("Data");
        Assert.Equal(("key-A1", "its stored payload is not valid JSON"), (notice.GetProperty("Key").GetString(), notice.GetProperty("Reason").GetString()));
    }

    [Fact]
    public async Task After_a_fatal_error_a_new_publisher_sends_what_the_old_one_could_not()
    {
        Store(Line("A1"));
        _kafka.Answer = n => n == 1 ? Task.FromException(new PublishException("Local_Fatal: Local: Fatal error", fatal: true)) : null;
        using var sender = Sender();

        await sender.StartAsync(CancellationToken.None);
        await Drive(() => _outbox.Pending() == 0);
        await sender.StopAsync(CancellationToken.None);

        Assert.Equal(2, _kafka.Made); // one at startup, one after the fatal error
        Assert.Equal(["key-A1"], Sent());
    }

    /// <summary>`docker stop` mid-batch: what Kafka acknowledged is marked, so a restart does not send it again.</summary>
    [Fact]
    public async Task Stopping_mid_batch_marks_what_was_acknowledged_and_leaves_the_rest_for_after_the_restart()
    {
        Store(Line("A1"), Line("A2"));
        var neverAnswered = new TaskCompletionSource(); // Python equivalent: an asyncio.Future nobody resolves
        _kafka.Answer = n => n == 2 ? neverAnswered.Task : null;
        using var sender = Sender();

        await sender.StartAsync(CancellationToken.None);
        await Until(() => _kafka.Sends == 3 && _kafka.Acknowledged.Count == 2); // A1 and the FileReceived answered, A2 never
        var stopping = sender.StopAsync(CancellationToken.None);
        await Drive(() => stopping.IsCompleted); // the stop waits out its grace period on the clock
        await stopping;

        Assert.Equal(["key-A2"], _outbox.Unsent(10).Select(e => e.Key));
        Assert.Contains(_logger.Entries, e => e.Contains("stopping; 1 events waiting", StringComparison.Ordinal));
    }

    /// <summary>The stop waits a moment for the batch in flight, so an acknowledgement just after the signal is not sent again.</summary>
    [Fact]
    public async Task An_acknowledgement_arriving_just_after_the_stop_signal_is_still_marked()
    {
        Store(Line("A1"), Line("A2"));
        var late = new TaskCompletionSource();
        _kafka.Answer = n => n == 2 ? late.Task : null;
        using var sender = Sender();

        await sender.StartAsync(CancellationToken.None);
        await Until(() => _kafka.Sends == 3); // A1, A2 (answered late) and the file's FileReceived
        var stopping = sender.StopAsync(CancellationToken.None);
        // The clock is not moving, so a sender waiting out its grace is still waiting after this.
        await Task.WhenAny(stopping, Task.Delay(500, TestContext.Current.CancellationToken));
        late.SetResult();
        await Drive(() => stopping.IsCompleted);
        await stopping;

        Assert.Empty(_outbox.Unsent(10));
    }

    [Fact]
    public async Task The_agent_tells_the_cloud_what_waits_every_interval_with_no_event_time()
    {
        Store(Line("A1"), Line("A2"), Line("A3"), Line("A4")); // and the file's FileReceived: 5 events
        var oldest = _outbox.Unsent(1)[0].StoredAt;
        using var sender = Sender(batchSize: 2, statusEvery: TimeSpan.FromSeconds(60));

        await sender.StartAsync(CancellationToken.None);
        await Until(() => Statuses().Count == 1);
        await Drive(() => _outbox.Pending() == 0);
        _time.Advance(TimeSpan.FromSeconds(60));
        await Until(() => Statuses().Count == 2);
        await sender.StopAsync(CancellationToken.None);

        var (first, later) = (Statuses()[0], Statuses()[1]);
        // The first went after the first batch of 2: 3 still waiting, the oldest of them stored when they all were.
        Assert.Equal((3, 0, oldest), (first.GetProperty("Data").GetProperty("Pending").GetInt64(),
            first.GetProperty("Data").GetProperty("Dead").GetInt64(), first.GetProperty("Data").GetProperty("OldestStoredAt").GetString()));
        Assert.Equal((0, JsonValueKind.Null), (later.GetProperty("Data").GetProperty("Pending").GetInt64(), later.GetProperty("Data").GetProperty("OldestStoredAt").ValueKind));
        Assert.Equal(60, later.GetProperty("Data").GetProperty("EverySeconds").GetInt32());
        Assert.All(Statuses(), m => Assert.Equal("Europe/London", m.GetProperty("Data").GetProperty("TimeZone").GetString())); // the cloud checks its own against it
        Assert.All(Statuses(), m =>
        {
            Assert.Equal(("STORE-001", AgentStatus.Connector), (m.GetProperty("StoreId").GetString(), m.GetProperty("Connector").GetString()));
            Assert.False(m.GetProperty("Data").TryGetProperty("OccurredAtUtc", out _)); // never moves the store's clock (ADR 014)
        });
        Assert.NotEqual(first.GetProperty("Key").GetString(), later.GetProperty("Key").GetString());
        Assert.All(_kafka.Acknowledged, m => Assert.Equal("STORE-001", m.Key)); // on the store's partition, after its events
    }

    [Fact]
    public async Task No_status_is_sent_while_Kafka_is_failing_and_the_first_after_it_follows_the_events()
    {
        Store(Line("A1"), Line("A2")); // 3 events: the first try fails for all of them
        _kafka.Answer = n => n <= 3 ? Task.FromException(new PublishException("Local_MsgTimedOut", fatal: false)) : null;
        using var sender = Sender(statusEvery: TimeSpan.FromSeconds(60));

        await sender.StartAsync(CancellationToken.None);
        await Until(() => _logger.Entries.Any(e => e.Contains("not acknowledged", StringComparison.Ordinal)));
        Assert.Empty(Statuses());
        await Drive(() => _outbox.Pending() == 0 && Statuses().Count == 1);
        await sender.StopAsync(CancellationToken.None);

        Assert.DoesNotContain(_logger.Entries, e => e.Contains("status not taken", StringComparison.Ordinal)); // none was even tried while failing
        Assert.Equal(AgentStatus.Type, _kafka.Acknowledged.Last().Message.GetProperty("Type").GetString()); // after the events it reports on
        Assert.Equal(0, Statuses()[0].GetProperty("Data").GetProperty("Pending").GetInt64());
    }

    [Fact]
    public async Task A_status_Kafka_never_answers_holds_up_nothing()
    {
        var never = new TaskCompletionSource().Task;
        _kafka.Answer = n => n == 1 ? never : null; // the first send is the status: the outbox is empty
        using var sender = Sender(statusEvery: TimeSpan.FromSeconds(60));

        await sender.StartAsync(CancellationToken.None);
        await Until(() => _kafka.Sends == 1);
        Store(Line("A1"));
        await Drive(() => _outbox.Pending() == 0); // the status's wait (5 s) ends, then the event goes
        await sender.StopAsync(CancellationToken.None);

        Assert.Equal(["key-A1"], Sent());
    }
}
