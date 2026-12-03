using EdgeAgent;
using EdgeAgent.FileDrop;

// Host.CreateApplicationBuilder sets up configuration, logging, dependency injection and the
// console lifetime (which is what turns SIGTERM into orderly shutdown).
// Python equivalent: the wiring you would otherwise write by hand in `if __name__ == "__main__"`.
var builder = Host.CreateApplicationBuilder(args);

// The real system clock. Tests substitute a fake one. Registering the clock as a dependency
// is what makes time-based behaviour testable without sleeping.
builder.Services.AddSingleton(TimeProvider.System);

// The agent's settings (store, time zone, state folder), its outbox (outbox.db), and every
// enabled feed (POS exports, cooler sensors, the scheduling API). All settings are validated
// before the host starts: a wrong one crashes at boot with a clear message, not at 03:00 in a store.
builder.Services.AddEdgeAgent(builder.Configuration);

// One trace per file, from reading it to the cloud's alert (ADR 020); sent to Azure Monitor only
// when APPLICATIONINSIGHTS_CONNECTION_STRING is set.
builder.Services.AddTracing(builder.Configuration);

builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
