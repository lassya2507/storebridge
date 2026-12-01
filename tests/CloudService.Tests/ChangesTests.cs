using CloudService.Ingest;
using CloudService.Storage;
using Npgsql;

namespace CloudService.Tests;

/// <summary>The notice that a store's data changed (ADR 016, decision 4): what is read as one, and when PostgreSQL delivers it.</summary>
public sealed class ChangesTests(PostgresFixture postgres)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<string?, bool> Payloads => new()
    {
        { "alerts STORE-001", true },
        { "alerts", false },
        { "STORE-001", false },
        { "", false },
        { null, false },
        { "cooler STORE-001", false },                                       // no such panel
        { "Alerts STORE-001", false },                                       // panels are exact
        { "alerts STORE\u0007001", false },                                  // a control character
        { "alerts " + new string('S', EnvelopeReader.MaxIdLength + 1), false }, // over the ID limit
    };

    [Theory]
    [MemberData(nameof(Payloads))]
    public void Only_a_known_panel_and_a_valid_store_id_are_read_as_a_notice(string? payload, bool read)
    {
        Assert.Equal(read, Changes.TryRead(payload, out var panel, out var store));
        Assert.Equal(read ? ("alerts", "STORE-001") : (null, null), (panel, store));
    }

    [Fact]
    public void The_events_panel_is_a_notice_too()
    {
        Assert.True(Changes.TryRead("events STORE-001", out var panel, out var store));
        Assert.Equal(("events", "STORE-001"), (panel, store));
    }

    [Fact]
    public async Task A_notice_is_delivered_only_when_its_transaction_commits()
    {
        await using var db = await postgres.DatabaseAsync();
        await using var notices = await HeardNotices.ListenAsync(db.Reader, Ct);
        await using var connection = await db.Ingest.OpenConnectionAsync(Ct);

        await using (var rolledBack = await connection.BeginTransactionAsync(Ct))
        {
            await Changes.NotifyAsync(rolledBack, Changes.Alerts, ["STORE-001"], Ct);
            await rolledBack.RollbackAsync(Ct);
        }
        Assert.Empty(await notices.TakeAsync(Ct));

        await using (var committed = await connection.BeginTransactionAsync(Ct))
        {
            await Changes.NotifyAsync(committed, Changes.Alerts, ["STORE-002"], Ct);
            Assert.Empty(await notices.TakeAsync(Ct)); // sent, not yet delivered
            await committed.CommitAsync(Ct);
        }
        Assert.Equal(["alerts STORE-002"], await notices.TakeAsync(Ct));

        await using (var both = await connection.BeginTransactionAsync(Ct))
        {
            await Changes.NotifyAsync(both, Changes.Alerts, ["STORE-001", "STORE-002"], Ct);
            await both.CommitAsync(Ct);
        }
        Assert.Equal(["alerts STORE-001", "alerts STORE-002"], (await notices.TakeAsync(Ct)).Order());
    }
}

/// <summary>A test's own LISTEN on the changes channel: what PostgreSQL delivered to it.</summary>
internal sealed class HeardNotices : IAsyncDisposable
{
    private readonly NpgsqlConnection _connection;
    private readonly List<string> _heard = [];

    private HeardNotices(NpgsqlConnection connection)
    {
        _connection = connection;
        connection.Notification += (_, e) => _heard.Add(e.Payload);
    }

    public static async Task<HeardNotices> ListenAsync(NpgsqlDataSource db, CancellationToken ct)
    {
        var heard = new HeardNotices(await db.OpenConnectionAsync(ct));
        await using var listen = new NpgsqlCommand($"LISTEN {Changes.Channel}", heard._connection);
        await listen.ExecuteNonQueryAsync(ct);
        return heard;
    }

    /// <summary>Everything delivered so far, once none has arrived for half a second.</summary>
    public async Task<IReadOnlyList<string>> TakeAsync(CancellationToken ct)
    {
        while (await _connection.WaitAsync(TimeSpan.FromMilliseconds(500), ct))
        {
        }
        var taken = _heard.ToList();
        _heard.Clear();
        return taken;
    }

    public ValueTask DisposeAsync() => _connection.DisposeAsync();
}
