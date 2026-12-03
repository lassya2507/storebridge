using System.Security.Cryptography;
using CloudService.Ingest;
using Npgsql;
using NpgsqlTypes;

namespace CloudService.Storage;

/// <summary>What happened to a batch's messages. Each lands in exactly one.</summary>
/// <param name="Stored">New events, in <c>events</c>.</param>
/// <param name="Repeats">Identical copies of stored events (the edge sent them again), in <c>repeats</c>.</param>
/// <param name="ReRead">Messages this service had already recorded (read again after a crash or rebalance): nothing written.</param>
/// <param name="Rejected">Messages that cannot be events, in <c>rejected</c> with the reason.</param>
public readonly record struct BatchOutcome(int Stored, int Repeats, int ReRead, int Rejected)
{
    public static BatchOutcome operator +(BatchOutcome a, BatchOutcome b) =>
        new(a.Stored + b.Stored, a.Repeats + b.Repeats, a.ReRead + b.ReRead, a.Rejected + b.Rejected);
}

/// <summary>Where the consumer's batches go: PostgreSQL, or a fake in tests. Python equivalent: a <c>typing.Protocol</c>.</summary>
public interface IEventStore
{
    /// <summary>Stores a batch in one transaction; returns only once it is committed.</summary>
    Task<BatchOutcome> StoreAsync(IReadOnlyList<KafkaMessage> batch, CancellationToken ct);
}

/// <summary>
/// Stores Kafka messages in PostgreSQL (ADR 013, decision 2). Re-storing a message changes nothing,
/// so the consumer may read any message again.
/// </summary>
public sealed class EventStore(NpgsqlDataSource db) : IEventStore
{
    private readonly NpgsqlDataSource _db = db ?? throw new ArgumentNullException(nameof(db));

    public async Task<BatchOutcome> StoreAsync(IReadOnlyList<KafkaMessage> batch, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(batch);
        var read = batch.Select(m =>
        {
            var (envelope, reason) = EnvelopeReader.Read(m.Key, m.Value);
            return new Incoming(m, envelope, reason, SHA256.HashData(m.Value ?? []));
        }).ToList();
        try
        {
            return await InOneTransaction(read, ct).ConfigureAwait(false);
        }
        catch (PostgresException e) when (MayBeOneMessage(e))
        {
            // PostgreSQL refused the data, and any one message may be the cause. One transaction
            // each, so only a message refused on its own is rejected, and the rest are stored.
            var total = default(BatchOutcome);
            foreach (var one in read)
            {
                try
                {
                    total += await InOneTransaction([one], ct).ConfigureAwait(false);
                }
                catch (PostgresException alone) when (MayBeOneMessage(alone))
                {
                    var refused = one with { Reason = $"PostgreSQL refused it ({alone.SqlState}: {alone.MessageText})" };
                    total += await InOneTransaction([refused], ct).ConfigureAwait(false);
                }
            }
            return total;
        }
    }

    /// <summary>SQLSTATE class 22 (data exception) or 54 (over a limit): about the data, so maybe one message's.</summary>
    private static bool MayBeOneMessage(PostgresException e) => e.SqlState.StartsWith("22", StringComparison.Ordinal) || e.SqlState.StartsWith("54", StringComparison.Ordinal);

    private async Task<BatchOutcome> InOneTransaction(IReadOnlyList<Incoming> read, CancellationToken ct)
    {
        await using var connection = await _db.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(ct).ConfigureAwait(false);
        using var sql = new Statements(connection);
        var outcome = default(BatchOutcome);
        var changed = new HashSet<string>(StringComparer.Ordinal);
        foreach (var one in read)
        {
            var stored = await Store(sql, one, ct).ConfigureAwait(false);
            outcome += stored;
            if (stored.Stored > 0)
            {
                changed.Add(one.Envelope!.StoreId);
            }
        }
        // The dashboard hears of new events only once they are committed (ADR 016); repeats and re-reads change nothing.
        await Changes.NotifyAsync(transaction, Changes.Events, changed, ct).ConfigureAwait(false);
        await transaction.CommitAsync(ct).ConfigureAwait(false);
        return outcome;
    }

    private static async Task<BatchOutcome> Store(Statements sql, Incoming one, CancellationToken ct)
    {
        var (m, envelope, sha) = (one.Message, one.Envelope, one.Sha256);
        if (one.Reason is not null || envelope is null)
        {
            // Refused by the checks (no envelope), or by PostgreSQL (an envelope whose store and key are known).
            return await sql.Reject(m, envelope?.StoreId ?? EnvelopeReader.StoreIdOf(m.Key), envelope?.Key, one.Reason!, sha, ct).ConfigureAwait(false)
                ? new(0, 0, 0, 1) : new(0, 0, 1, 0);
        }
        if (await sql.InsertEvent(m, envelope, sha, ct).ConfigureAwait(false))
        {
            return new(1, 0, 0, 0);
        }

        // An event with this store and key is already here.
        var first = await sql.FindEvent(envelope.StoreId, envelope.Key, ct).ConfigureAwait(false);
        if (first.Topic == m.Topic && first.Partition == m.Partition && first.Offset == m.Offset)
        {
            return new(0, 0, 1, 0); // this very message, read again
        }
        if (first.Sha256.AsSpan().SequenceEqual(sha))
        {
            return await sql.InsertRepeat(m, envelope, ct).ConfigureAwait(false) ? new(0, 1, 0, 0) : new(0, 0, 1, 0);
        }
        var conflict = $"same Key as the event at {first.Topic}/{first.Partition}/{first.Offset}, different content";
        return await sql.Reject(m, envelope.StoreId, envelope.Key, conflict, sha, ct).ConfigureAwait(false)
            ? new(0, 0, 0, 1) : new(0, 0, 1, 0);
    }

    /// <summary>A message, its envelope or the reason it has none, and the SHA-256 of its bytes.</summary>
    private sealed record Incoming(KafkaMessage Message, Envelope? Envelope, string? Reason, byte[] Sha256);

    /// <summary>The store's statements, built once per transaction and reused for each message.</summary>
    private sealed class Statements : IDisposable
    {
        private readonly NpgsqlCommand _insertEvent, _findEvent, _insertRepeat, _reject;

        public Statements(NpgsqlConnection c)
        {
            _insertEvent = new NpgsqlCommand("""
                INSERT INTO events (store_id, key, type, connector, source, stored_at, occurred_at, data,
                                    message_sha256, kafka_topic, kafka_partition, kafka_offset, trace)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                ON CONFLICT (store_id, key) DO NOTHING
                """, c);
            Add(_insertEvent, NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Text, NpgsqlDbType.Text,
                NpgsqlDbType.TimestampTz, NpgsqlDbType.TimestampTz, NpgsqlDbType.Jsonb, NpgsqlDbType.Bytea,
                NpgsqlDbType.Text, NpgsqlDbType.Integer, NpgsqlDbType.Bigint, NpgsqlDbType.Text);

            _findEvent = new NpgsqlCommand(
                "SELECT message_sha256, kafka_topic, kafka_partition, kafka_offset FROM events WHERE store_id = $1 AND key = $2", c);
            Add(_findEvent, NpgsqlDbType.Text, NpgsqlDbType.Text);

            _insertRepeat = new NpgsqlCommand("""
                INSERT INTO repeats (kafka_topic, kafka_partition, kafka_offset, store_id, key) VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
                """, c);
            Add(_insertRepeat, NpgsqlDbType.Text, NpgsqlDbType.Integer, NpgsqlDbType.Bigint, NpgsqlDbType.Text, NpgsqlDbType.Text);

            _reject = new NpgsqlCommand("""
                INSERT INTO rejected (kafka_topic, kafka_partition, kafka_offset, store_id, key, reason, message, message_sha256)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
                """, c);
            Add(_reject, NpgsqlDbType.Text, NpgsqlDbType.Integer, NpgsqlDbType.Bigint, NpgsqlDbType.Text, NpgsqlDbType.Text,
                NpgsqlDbType.Text, NpgsqlDbType.Bytea, NpgsqlDbType.Bytea);
        }

        /// <summary>True if the event is new; false if one with its store and key is already stored. It keeps the span that stored it (ADR 020).</summary>
        public async Task<bool> InsertEvent(KafkaMessage m, Envelope e, byte[] sha, CancellationToken ct) =>
            await Run(_insertEvent, ct, e.StoreId, e.Key, e.Type, e.Connector, e.Source,
                e.StoredAt.ToUniversalTime(), (object?)e.OccurredAt?.ToUniversalTime(), e.Data, sha,
                m.Topic, m.Partition, m.Offset, m.TraceParent).ConfigureAwait(false) == 1;

        public async Task<(byte[] Sha256, string Topic, int Partition, long Offset)> FindEvent(string storeId, string key, CancellationToken ct)
        {
            (_findEvent.Parameters[0].Value, _findEvent.Parameters[1].Value) = (storeId, key);
            await using var row = await _findEvent.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await row.ReadAsync(ct).ConfigureAwait(false))
            {
                throw new InvalidOperationException("an event refused as already stored was not found"); // cannot happen: rows are never deleted
            }
            return (row.GetFieldValue<byte[]>(0), row.GetString(1), row.GetInt32(2), row.GetInt64(3));
        }

        /// <summary>True if recorded now; false if this message was recorded before.</summary>
        public async Task<bool> InsertRepeat(KafkaMessage m, Envelope e, CancellationToken ct) =>
            await Run(_insertRepeat, ct, m.Topic, m.Partition, m.Offset, e.StoreId, e.Key).ConfigureAwait(false) == 1;

        /// <summary>True if recorded now; false if this message was recorded before.</summary>
        public async Task<bool> Reject(KafkaMessage m, string? storeId, string? key, string reason, byte[] sha, CancellationToken ct) =>
            await Run(_reject, ct, m.Topic, m.Partition, m.Offset, storeId, key, reason, m.Value ?? [], sha).ConfigureAwait(false) == 1;

        public void Dispose()
        {
            _insertEvent.Dispose();
            _findEvent.Dispose();
            _insertRepeat.Dispose();
            _reject.Dispose();
        }

        private static void Add(NpgsqlCommand command, params NpgsqlDbType[] types)
        {
            foreach (var type in types)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type });
            }
        }

        private static Task<int> Run(NpgsqlCommand command, CancellationToken ct, params object?[] values)
        {
            for (var i = 0; i < values.Length; i++)
            {
                command.Parameters[i].Value = values[i] ?? DBNull.Value;
            }
            return command.ExecuteNonQueryAsync(ct);
        }
    }
}
