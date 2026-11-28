using Microsoft.Extensions.Logging;

namespace EdgeAgent.Tests;

/// <summary>
/// An <see cref="ILogger{T}"/> that keeps every formatted message so a test can assert on it.
/// Logs are how we will prove the agent's behaviour in later steps too, so this is shared.
/// Python equivalent: pytest's `caplog` fixture.
/// </summary>
internal sealed class ListLogger<T> : ILogger<T>
{
    private readonly List<string> _entries = [];
    private readonly object _gate = new();

    public IReadOnlyList<string> Entries
    {
        get
        {
            // Copied under the lock: the worker logs from a background thread while the
            // test reads from the test thread.
            lock (_gate)
            {
                return _entries.ToArray();
            }
        }
    }

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        ArgumentNullException.ThrowIfNull(formatter);

        lock (_gate)
        {
            _entries.Add(formatter(state, exception));
        }
    }
}

/// <summary>
/// Keeps every entry from every category with its level, for loggers a test does not create
/// itself (a library's). Python equivalent: pytest's <c>caplog.records</c>.
/// </summary>
internal sealed class ListLoggerProvider : ILoggerProvider
{
    private readonly List<(string Category, LogLevel Level, string Message)> _entries = [];

    public IReadOnlyList<(string Category, LogLevel Level, string Message)> Entries
    {
        get
        {
            lock (_entries)
            {
                return _entries.ToArray();
            }
        }
    }

    public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);

    public void Dispose()
    {
    }

    private sealed class Logger(ListLoggerProvider owner, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            lock (owner._entries)
            {
                owner._entries.Add((category, logLevel, formatter(state, exception)));
            }
        }
    }
}
