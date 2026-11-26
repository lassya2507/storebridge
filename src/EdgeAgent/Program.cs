using EdgeAgent;
using EdgeAgent.FileDrop;

// Host.CreateApplicationBuilder sets up configuration, logging, dependency injection and the
// console lifetime (which is what turns SIGTERM into orderly shutdown).
// Python equivalent: the wiring you would otherwise write by hand in `if __name__ == "__main__"`.
var builder = Host.CreateApplicationBuilder(args);

// Bind the EdgeAgent configuration section and validate it before the host starts.
// ValidateOnStart means a bad HeartbeatSeconds crashes at boot with a clear message,
// rather than at 03:00 in a store.
builder.Services
    .AddOptions<EdgeAgentOptions>()
    .Bind(builder.Configuration.GetSection(EdgeAgentOptions.SectionName))
    .ValidateDataAnnotations()
    .ValidateOnStart();

// The real system clock. Tests substitute a fake one. Registering the clock as a dependency
// is what makes time-based behaviour testable without sleeping.
builder.Services.AddSingleton(TimeProvider.System);

// The POS file-drop connector, its ledger and the stand-in store, all configured from
// EdgeAgent:PosDrop and validated at startup.
builder.Services.AddPosFileDrop(builder.Configuration);

builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
