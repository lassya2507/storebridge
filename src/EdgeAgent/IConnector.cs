using EdgeAgent.Csv;
using EdgeAgent.FileDrop;

namespace EdgeAgent;

/// <summary>
/// One source the agent reads from: the POS export folder, the cooler sensor folder, the scheduling
/// API. The Worker polls every registered connector on each tick.
/// </summary>
public interface IConnector
{
    /// <summary>Shown in logs, e.g. "POS".</summary>
    string Name { get; }

    /// <summary>
    /// One pass. Throws if the source cannot be read at all; the Worker logs it and tries again on
    /// the next tick. `Task` is .NET's awaitable, like a Python coroutine from an <c>async def</c>.
    /// </summary>
    Task PollAsync(CancellationToken cancellationToken);
}

/// <summary>A record the outbox can store and send: a POS line, a sensor reading, a shift.</summary>
public interface IRecord
{
    /// <summary>Same event, same key, however many times it is read or sent.</summary>
    string IdempotencyKey { get; }
}

/// <summary>Everything one pass read from one source: a file, or a page of an API's results.</summary>
/// <param name="Source">A file path, or the API endpoint the page came from.</param>
/// <param name="ResolvedCutOffRow">
/// A row that an earlier read of this same file quarantined as cut off, and that this read found
/// complete. The store marks that quarantine entry resolved. Null when there is none.
/// </param>
public sealed record SourceRead<T>(
    string Source,
    IReadOnlyList<T> Records,
    IReadOnlyList<QuarantinedRow> Quarantined,
    int? ResolvedCutOffRow);

/// <summary>
/// Where a file-drop connector keeps its work: each file's ledger entry, and the events read from
/// the file, saved in one transaction. After a crash a file is either marked done with its events
/// stored, or neither. The outbox implements it; tests use a fake. Python equivalent: a
/// <c>typing.Protocol</c>.
/// </summary>
public interface IFileStore<T> where T : IRecord
{
    /// <summary>Every ledger entry saved so far, oldest first: the ledger is rebuilt from them at startup.</summary>
    IReadOnlyList<LedgerEntry> LedgerEntries();

    /// <summary>Saves the entry, and the file's events if it was read. Durable when it returns; throws if it cannot save.</summary>
    void Save(LedgerEntry entry, SourceRead<T>? read);
}

/// <summary>
/// Where an API connector keeps its work: its sync state, and the events of the page that moved
/// it, saved in one transaction. The state never gets ahead of what was stored.
/// </summary>
public interface ISyncStore<T> where T : IRecord
{
    /// <summary>The state last saved, as the connector wrote it (JSON); null before the first save.</summary>
    string? LoadState();

    /// <summary>Saves the state, and a page's events if one came with it. Durable when it returns; throws if it cannot save.</summary>
    void Save(string state, SourceRead<T>? page);
}
