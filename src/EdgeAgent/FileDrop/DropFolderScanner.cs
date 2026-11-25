namespace EdgeAgent.FileDrop;

/// <summary>What the scanner concluded about one file on this pass.</summary>
/// <remarks>Python equivalent: <c>class Readiness(enum.Enum)</c>.</remarks>
public enum Readiness
{
    /// <summary>Seen for the first time, or changed since the last pass: it may still be written.</summary>
    NotReady,

    /// <summary>Same size and last-write time for at least the settle time: safe to read.</summary>
    Ready,

    /// <summary>Over the size limit. Decided from the file system's size alone; never opened.</summary>
    TooLarge,

    /// <summary>
    /// A link (symbolic link), decided on the first sighting and never opened: it can point
    /// anywhere, including the answer key outside the drop folder. Also a file the agent is not
    /// permitted to open, so it is reported instead of waiting forever.
    /// </summary>
    Refused,

    /// <summary>
    /// Unchanged for the long wait, but the last line has no newline: the writer probably
    /// stopped mid-row. Safe to read, but the unfinished last line must be quarantined, never
    /// trusted: a row cut inside its last field can still have the right number of fields.
    /// </summary>
    Unterminated,

    /// <summary>
    /// Zero bytes for at least the settle time. Never opened: a named pipe or a device also
    /// reports zero bytes, and opening a pipe blocks forever. An empty export has nothing to
    /// read anyway, but it is reported, because a till writing nothing is worth knowing.
    /// </summary>
    Empty,
}

/// <param name="LastWriteUtc">The file's modified time as the file system reports it.</param>
public sealed record ScannedFile(string Path, long SizeBytes, DateTime LastWriteUtc, Readiness Readiness);

/// <summary>
/// Looks at a drop folder and decides which files are finished. A till does not tell us when it
/// has finished writing an export, so a file counts as finished only once its size and modified
/// time have stayed the same for <c>settleTime</c>, measured on our own clock.
/// </summary>
/// <remarks>
/// A finished export ends with a newline, so a file that is stable but does not is given longer
/// (<c>unterminatedAfter</c>) before it is read. That stops most half-written files reaching the
/// parser, instead of their cut-off last row landing in quarantine. Only reads, so it works on a
/// read-only mount; the one file it opens is to read its last byte.
/// A file's age alone is not trusted: its modified time is set by whichever machine wrote it,
/// and that clock may be wrong. So a file seen for the first time is never ready, however old it
/// looks. The cost is one settle time of delay after the agent starts.
/// </remarks>
public sealed class DropFolderScanner
{
    private readonly DirectoryInfo _folder;
    private readonly string _pattern;
    private readonly long _maxFileBytes;
    private readonly TimeSpan _settleTime;
    private readonly TimeSpan _unterminatedAfter;
    private readonly TimeProvider _time;

    // Matches "*.CSV" from a Windows till as well as "*.csv". Hidden files (".name" on Linux),
    // such as an editor's temporary copy, are skipped by default.
    private static readonly EnumerationOptions Options = new()
    {
        MatchCasing = MatchCasing.CaseInsensitive,
        RecurseSubdirectories = false,
    };

    // What each file looked like when we last saw it change. Python equivalent: a dict.
    private readonly Dictionary<string, Observation> _seen = new(StringComparer.Ordinal);

    public DropFolderScanner(
        string folder, string pattern, long maxFileBytes, TimeSpan settleTime, TimeSpan unterminatedAfter,
        TimeProvider time)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(folder);
        ArgumentException.ThrowIfNullOrWhiteSpace(pattern);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFileBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(settleTime.Ticks, nameof(settleTime));
        ArgumentOutOfRangeException.ThrowIfLessThan(unterminatedAfter, settleTime);
        ArgumentNullException.ThrowIfNull(time);

        _folder = new DirectoryInfo(folder);
        _pattern = pattern;
        _maxFileBytes = maxFileBytes;
        _settleTime = settleTime;
        _unterminatedAfter = unterminatedAfter;
        _time = time;
    }

    /// <summary>One pass over the folder. Call it on a timer; each call compares with the last.</summary>
    public IReadOnlyList<ScannedFile> Scan()
    {
        var now = _time.GetUtcNow();
        var results = new List<ScannedFile>();
        var present = new HashSet<string>(StringComparer.Ordinal);

        foreach (var file in _folder.EnumerateFiles(_pattern, Options))
        {
            // Checked before anything else: a link's size and time describe its target, not
            // the link. Bitwise flag test; Python equivalent: `if mode & stat.S_IFLNK`.
            if ((file.Attributes & FileAttributes.ReparsePoint) != 0)
            {
                present.Add(file.FullName);
                results.Add(new ScannedFile(file.FullName, 0, default, Readiness.Refused));
                continue;
            }

            long size;
            DateTime lastWrite;
            try
            {
                size = file.Length;
                lastWrite = file.LastWriteTimeUtc;
            }
            catch (FileNotFoundException)
            {
                continue; // deleted between listing the folder and reading its size
            }

            present.Add(file.FullName);
            results.Add(new ScannedFile(file.FullName, size, lastWrite, Decide(file.FullName, size, lastWrite, now)));
        }

        // Forget files that are gone, so the dictionary does not grow without bound.
        foreach (var gone in _seen.Keys.Where(p => !present.Contains(p)).ToList())
        {
            _seen.Remove(gone);
        }

        results.Sort((a, b) => string.CompareOrdinal(a.Path, b.Path));
        return results;
    }

    private Readiness Decide(string path, long size, DateTime lastWrite, DateTimeOffset now)
    {
        if (size > _maxFileBytes)
        {
            return Readiness.TooLarge;
        }

        // TryGetValue is the C# form of Python's `before = seen.get(path)`, returning False
        // instead of None when the path has not been seen.
        if (!_seen.TryGetValue(path, out var before) || before.Size != size || before.LastWrite != lastWrite)
        {
            // New or changed: restart the settle clock from now.
            _seen[path] = new Observation(size, lastWrite, UnchangedSince: now);
            return Readiness.NotReady;
        }

        if (now - before.UnchangedSince < _settleTime)
        {
            return Readiness.NotReady;
        }

        // A till may create the file a moment before writing to it, so zero bytes is only
        // reported once it has stayed that way for the settle time.
        if (size == 0)
        {
            return Readiness.Empty;
        }

        // The one place a file is opened: stable, not empty and not a link, so not a pipe.
        bool endsWithNewline;
        try
        {
            endsWithNewline = LastByte(path) == '\n'; // "\r\n" endings also end in '\n'
        }
        catch (UnauthorizedAccessException)
        {
            return Readiness.Refused;
        }
        catch (IOException)
        {
            return Readiness.NotReady; // deleted, shrunk or locked by the writer: look again next pass
        }

        if (endsWithNewline)
        {
            return Readiness.Ready;
        }
        return now - before.UnchangedSince >= _unterminatedAfter ? Readiness.Unterminated : Readiness.NotReady;
    }

    /// <summary>Python equivalent: <c>f.seek(-1, os.SEEK_END); f.read(1)</c>.</summary>
    private static int LastByte(string path)
    {
        // FileShare.ReadWrite: the till may still have the file open for writing; never block it.
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        stream.Seek(-1, SeekOrigin.End);
        return stream.ReadByte();
    }

    private sealed record Observation(long Size, DateTime LastWrite, DateTimeOffset UnchangedSince);
}
