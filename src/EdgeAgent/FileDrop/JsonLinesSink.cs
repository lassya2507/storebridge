using System.Text.Json;

namespace EdgeAgent.FileDrop;

/// <summary>
/// Stand-in store until item 4's SQLite outbox: appends what each read produced to two JSON Lines
/// files in the agent's state folder and forces them to disk. Nothing leaves the store PC yet.
/// </summary>
/// <remarks>
/// A log, not a database. A re-read file's records and bad rows are appended again; their keys are
/// what let the outbox keep one copy of each. Quarantine entries and resolutions are both events,
/// so the open problems are the quarantine entries with no later resolution for the same file,
/// row and reason.
/// </remarks>
public sealed class JsonLinesSink<T> : IRecordSink<T>, IDisposable
{
    private readonly FileStream _records;
    private readonly FileStream _quarantine;

    /// <param name="recordsFile">e.g. <c>pos-lines.jsonl</c>; the quarantine file is named alongside.</param>
    public JsonLinesSink(string stateFolder, string recordsFile, string quarantineFile)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stateFolder);
        Directory.CreateDirectory(stateFolder);
        _records = OpenForAppend(Path.Combine(stateFolder, recordsFile));
        try
        {
            _quarantine = OpenForAppend(Path.Combine(stateFolder, quarantineFile));
        }
        catch
        {
            _records.Dispose();
            throw;
        }
    }

    public void Store(FileRead<T> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        var source = Path.GetFileName(read.SourcePath);

        foreach (var record in read.Records)
        {
            Append(_records, record);
        }
        foreach (var row in read.Quarantined)
        {
            Append(_quarantine, new QuarantineEvent("quarantined", source, row.Row, row.Reason, row.Key, row.Content));
        }
        if (read.ResolvedCutOffRow is { } resolved)
        {
            Append(_quarantine, new QuarantineEvent(
                "resolved", source, resolved, FileDropConnector.UnterminatedReason, Key: null, Content: null));
        }

        // Durable before returning: the connector marks the file done straight after this.
        _records.Flush(flushToDisk: true);
        _quarantine.Flush(flushToDisk: true);
    }

    public void Dispose()
    {
        _records.Dispose();
        _quarantine.Dispose();
    }

    // FileShare.Read: people can read the files while the agent runs; no other process may write.
    private static FileStream OpenForAppend(string path) =>
        new(path, FileMode.Append, FileAccess.Write, FileShare.Read);

    private static void Append<TValue>(FileStream stream, TValue value)
    {
        stream.Write(JsonSerializer.SerializeToUtf8Bytes(value));
        stream.WriteByte((byte)'\n');
    }
}

/// <param name="Event">"quarantined", or "resolved" when a re-read found a cut-off row complete.</param>
internal sealed record QuarantineEvent(string Event, string Source, int Row, string Reason, string? Key, string? Content);
