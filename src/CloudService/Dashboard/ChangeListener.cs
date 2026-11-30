using System.Threading.Channels;
using CloudService.Storage;
using Microsoft.AspNetCore.SignalR;
using Npgsql;

namespace CloudService.Dashboard;

/// <summary>
/// Hears PostgreSQL's notices (<see cref="Changes"/>) and rings the named store's open pages
/// (ADR 016, decision 4). Two loops:
/// <list type="bullet">
/// <item>The listener: one connection of its own, which never opens a transaction (one left open
/// would hold back every notice and, at 8 GB, make the consumer's commits fail). Every
/// <see cref="CheckEvery"/> of quiet it reads <c>pg_notification_queue_usage()</c>, which also finds a
/// dead link. After every (re)connect it rings every page, because notices sent while it was away
/// are gone.</item>
/// <item>The pusher: rings a store's pages at once, then at most once per <see cref="PushEvery"/>,
/// however many notices come in between.</item>
/// </list>
/// Python equivalent: an asyncio task on psycopg's <c>conn.notifies()</c>, and a second task that
/// drains a set once a second.
/// </summary>
public sealed class ChangeListener(string connectionString, IHubContext<StoreHub> hub, TimeProvider time, ILogger<ChangeListener> logger)
    : BackgroundService
{
    /// <summary>The listener's name in <c>pg_stat_activity</c>.</summary>
    public const string ApplicationName = "storebridge-dashboard-listener";

    public static readonly TimeSpan PushEvery = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan CheckEvery = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan LongestPause = TimeSpan.FromSeconds(30);

    /// <summary>A queue this full is a warning: it fills only while some session sits in a transaction.</summary>
    private const double QueueWarning = 0.5;

    // Its own connection, never pooled: closing it really closes it, and nothing else ever uses it.
    private readonly string _connectionString = new NpgsqlConnectionStringBuilder(connectionString)
    {
        ApplicationName = ApplicationName,
        Pooling = false,
    }.ConnectionString;

    private readonly Lock _lock = new();
    private readonly HashSet<(string Panel, string Store)> _pending = [];

    // A doorbell: one ring waits however many notices came in. Python: asyncio.Event.
    private readonly Channel<bool> _doorbell = Channel.CreateBounded<bool>(new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite });

    /// <summary>Both loops; if either fails, the other stops and the failure ends the service (and the container restarts it).</summary>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var both = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        Task[] loops = [ListenAsync(both.Token), PushAsync(both.Token)];
        await Task.WhenAny(loops).ConfigureAwait(false);
        await both.CancelAsync().ConfigureAwait(false);
        await Task.WhenAll(loops).ConfigureAwait(false);
    }

    private async Task ListenAsync(CancellationToken ct)
    {
        var failures = 0;
        try
        {
            while (true)
            {
                TimeSpan pause;
                try
                {
                    await using var connection = new NpgsqlConnection(_connectionString);
                    connection.Notification += (_, e) => Heard(e.Payload);
                    await connection.OpenAsync(ct).ConfigureAwait(false);
                    await using (var listen = new NpgsqlCommand($"LISTEN {Changes.Channel}", connection))
                    {
                        await listen.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                    if (failures > 0)
                    {
                        logger.LogInformation("Dashboard: listening again after {Failures} failed tries", failures);
                    }
                    failures = 0;

                    // Listening first, then the ring: any change committed before this point is in the
                    // re-read, and any after it sends a notice.
                    foreach (var panel in Changes.Panels)
                    {
                        await hub.Clients.All.SendAsync(StoreHub.Changed, panel, ct).ConfigureAwait(false);
                    }

                    while (true)
                    {
                        if (!await connection.WaitAsync(CheckEvery, ct).ConfigureAwait(false))
                        {
                            await CheckQueueAsync(connection, ct).ConfigureAwait(false);
                        }
                    }
                }
                catch (NpgsqlException e) when (!ct.IsCancellationRequested)
                {
                    pause = Pause(++failures);
                    logger.LogWarning("Dashboard: not listening to PostgreSQL ({Error}); trying again in {Seconds:0.#} s",
                        e is PostgresException p ? p.SqlState : e.GetType().Name, pause.TotalSeconds);
                }
                await Task.Delay(pause, time, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Stopping.
        }
    }

    private void Heard(string payload)
    {
        // Anything that is not "<panel> <store ID>" is ignored: a notice only makes a page re-read its own store.
        if (!Changes.TryRead(payload, out var panel, out var store))
        {
            return;
        }
        lock (_lock)
        {
            _pending.Add((panel, store));
        }
        _doorbell.Writer.TryWrite(true);
    }

    private async Task PushAsync(CancellationToken ct)
    {
        try
        {
            while (await _doorbell.Reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                _doorbell.Reader.TryRead(out _);
                (string Panel, string Store)[] due;
                lock (_lock)
                {
                    due = [.. _pending];
                    _pending.Clear();
                }
                foreach (var (panel, store) in due)
                {
                    await hub.Clients.Group(StoreHub.Group(store)).SendAsync(StoreHub.Changed, panel, ct).ConfigureAwait(false);
                }
                // What arrives now waits for the next turn: one ring per store per second at most.
                await Task.Delay(PushEvery, time, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    private async Task CheckQueueAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT pg_notification_queue_usage()", connection);
        var usage = (double)(await command.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
        if (usage >= QueueWarning)
        {
            logger.LogWarning("PostgreSQL's notice queue is {Usage:P0} full: a session is holding a transaction open; at 100% the consumer's commits fail", usage);
        }
    }

    /// <summary>1 s after the first failure, doubling to 30 s, each between half and all of that at random.</summary>
    private static TimeSpan Pause(int failures)
    {
        var ceiling = Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), LongestPause.TotalSeconds);
        return TimeSpan.FromSeconds(ceiling * (0.5 + (Random.Shared.NextDouble() / 2)));
    }
}
