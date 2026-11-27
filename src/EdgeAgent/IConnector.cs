using EdgeAgent.FileDrop;

namespace EdgeAgent;

/// <summary>
/// One source the agent reads from: the POS export folder, the cooler sensor folder, and later a
/// REST API. The Worker polls every registered connector on each tick.
/// </summary>
public interface IConnector
{
    /// <summary>Shown in logs, e.g. "POS".</summary>
    string Name { get; }

    /// <summary>One pass. Throws if the source cannot be read at all; the Worker logs and retries.</summary>
    IReadOnlyList<LedgerEntry> Poll();
}
