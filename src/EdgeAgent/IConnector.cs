using EdgeAgent.Csv;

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
/// Where a connector puts what it read. Item 4's SQLite outbox will implement this.
/// Python equivalent: a <c>typing.Protocol</c> with one method.
/// </summary>
public interface IRecordSink<T>
{
    /// <summary>
    /// Stores one read. Must be durable when it returns, because the connector marks the read done
    /// straight afterwards. Throws if it cannot store.
    /// </summary>
    void Store(SourceRead<T> read);
}
