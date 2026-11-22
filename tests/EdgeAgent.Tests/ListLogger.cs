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
