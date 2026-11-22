# PROGRESS

One entry per session, newest first. Claude Code reads the "Next step" line at the start of each session.

**Next step:** simulator — one store-day of POS CSVs and cooler readings with labelled incidents
(catch-up item 2). Datasets are researched and chosen but **nothing is downloaded yet**; see
"Decisions pending" below.

---

## Sun Nov 22, 2026 — catch-up item 1: edge agent as a .NET Worker Service in Docker

### Built

- **Solution and projects.** `StoreBridge.slnx` (.NET 10's XML solution format),
  `Directory.Build.props` for settings shared by every project (`net10.0`, nullable reference
  types, implicit usings, warnings-as-errors, invariant globalization).
- **Edge agent** (`src/EdgeAgent/`): a Worker Service whose `BackgroundService` loop logs a
  heartbeat on a configurable interval. Settings come from `EdgeAgentOptions`
  (`HeartbeatSeconds`, default 30, `[Range(1, 3600)]`), bound from configuration and validated at
  startup so a bad value fails at boot instead of leaving a silently dead agent in a store. The
  clock is injected (`TimeProvider`) rather than read from the ambient system.
- **Tests** (`tests/EdgeAgent.Tests/`): two real behaviour tests, not placeholders — three
  heartbeats on an advancing `FakeTimeProvider`, and a clean stop when the host shuts down — plus a
  reusable `ListLogger<T>` that captures log output for assertions.
- **Container** (`src/EdgeAgent/Dockerfile`, root `.dockerignore`): multi-stage build, exact pinned
  base image tags, non-root user, exec-form entry point so the app is PID 1 and hears SIGTERM.
- **Migrated** the test project from xUnit v2 to xUnit v3 on the Microsoft Testing Platform
  (`global.json` selects the runner), and removed three dependencies.
- **Docs:** `docs/learning-notes.md`, ADR 001 (worker-in-a-container), ADR 002 (.NET 10 LTS and
  xUnit v3).

### Numbers measured (and how)

| Measurement | Value | How |
| --- | --- | --- |
| Test suite | 2 passed, 0 failed, **0 warnings** | `dotnet test`; warnings-as-errors means a warning would have failed the build |
| Test suite duration | ~0.7 s total | `dotnet test` summary; the behaviour under test spans 90 simulated seconds, driven by `FakeTimeProvider` |
| Final image size | **363 MB** on disk (arm64) | `docker images storebridge-edge-agent:dev` |
| Runtime base image | **83 MB** compressed | MCR registry manifest, `runtime:10.0.15-noble-arm64v8`, summed layer sizes |
| SDK base image | **337 MB** compressed | same method, `sdk:10.0.404-noble-arm64v8` — so the multi-stage build removes ~254 MB from every store's pull |
| Container user | `uid=1654(app)`, non-root | `docker run --rm --entrypoint id storebridge-edge-agent:dev` |
| Container OS | Ubuntu 24.04.5 LTS | `cat /etc/os-release` inside the built image — verified, not assumed |
| SDK present in final image? | **No** | `/usr/share/dotnet/sdk` does not exist in the runtime image |
| Heartbeat interval honoured | 2.000 s apart | ran with `-e EdgeAgent__HeartbeatSeconds=2`; log timestamps 17:07:18.151 / :20.151 / :22.151 — proves configuration crosses the container boundary with no rebuild |
| **Graceful shutdown** | **exit code 0**, under 1 s | `docker stop` then `docker inspect --format '{{.State.ExitCode}}'` |
| Vulnerable dependencies | none | `dotnet list package --vulnerable --include-transitive` |

### Learned

- `TimeProvider` + `PeriodicTimer` + `FakeTimeProvider` is the .NET equivalent of `freezegun`:
  90 seconds of behaviour verifies in milliseconds.
- Container exit codes are readable: `0` clean, `143` (128+15) killed by SIGTERM, `137` (128+9)
  killed by SIGKILL after ignoring SIGTERM for the grace period.
- `.NET 10 LTS` and `.NET 11 STS` currently share an end-of-support date (2028-11-14), so the usual
  "LTS lasts longer" argument does not apply right now. ADR 002 records the real reasons.
- The .NET SDK and runtime container images use **different version lines** — `sdk:10.0.404-noble`
  pairs with `runtime:10.0.15-noble`. There is no `sdk:10.0.15`.

### Broke, and how I fixed it

1. **`dotnet sln add` failed**: "Could not find solution or directory `StoreBridge.sln`". .NET 10's
   `dotnet new sln` emits **`StoreBridge.slnx`**, the new XML format. Targeted the right file.
2. **Build error CS1061**, `ValidateDataAnnotations` not found. The method lives in a separate
   package; added `Microsoft.Extensions.Options.DataAnnotations`.
3. **Both tests failed with 0 heartbeats** — the significant one. Isolated it with a throwaway
   probe: `FakeTimeProvider` and `PeriodicTimer` each worked alone, and the worker only ticked when
   a delay preceded the first clock advance. **Root cause:** the worker logged "started" *before*
   constructing the `PeriodicTimer`, so the test advanced the clock while no timer was registered —
   and advancing a `FakeTimeProvider` with no registered timer is a **silent no-op**. **Fixed in the
   production code, not the test:** arm the timer first, then log, which also makes that log line
   truthfully mean "now ticking". The test uses it as a start barrier. Rejected the alternative of
   putting a sleep in the test.
4. **An invalid shutdown test.** `timeout` is not installed on macOS by default, so the first
   attempt stopped the container 91 ms after launch, before the host had installed its signal
   handler — exit code **143**. Re-ran with a polling wait and got the real result, exit **0**. The
   accidental 143 is a useful illustration of what the failing version looks like.
5. **A guessed package version.** I wrote `Microsoft.Extensions.TimeProvider.Testing 9.10.0` from
   memory without checking. Caught it, queried the NuGet index, and pinned the verified 10.11.1.
   This is why "verify, never guess" is now rule 1 in `CLAUDE.md`.

### Shipped

- Committed as `1bfd7b9` and pushed to a **private** repository on the personal GitHub account.
  Verified from the remote (not locally): 23 files, visibility PRIVATE, default branch `main`,
  not a fork, and no private file present. Goes public once item 2 lands.
- Git identity set to the GitHub `users.noreply` address, so the real address never appears in a
  public commit log. The skeleton commit was amended to replace the OS-invented
  `user@hostname` address; nothing had been pushed, so the rewrite was safe.
- Toolchain upgraded to SDK 10.0.404 / runtime 10.0.15 (10.0.15 is a security patch) and the
  previous SDK and runtime removed. Cold rebuild and full test suite verified afterwards.

### Decisions pending (nothing acted on)

- **Datasets for item 2.** Researched against primary sources, nothing downloaded. Proposal:
  *UCI Online Retail II* (CC BY 4.0) for basket size and within-day timing dispersion; *Instacart
  2017* for the grocery hour-of-day curve only; *FDA Food Code* for the 41 °F cooler threshold so
  the alert rule cites a public basis. Incidents stay simulator-injected, because they are the
  answer key the alert evals grade against. Commit fitted aggregate parameters only, never raw
  data. To be recorded as ADR 003 when item 2 starts.
- **Docker Desktop memory** is currently ~4.1 GB. Needs raising to 6–8 GB before item 4 adds Kafka
  and item 5 adds PostgreSQL.
- **SDK pinning** in `global.json`, when CI is set up, so the build machine cannot drift from the
  laptop.

---

## Sun Nov 8, 2026 — setup

- **Built:** [fill in]
- **Learned:** [fill in]
- **Broke, and how I fixed it:** [fill in]
- **Numbers measured (and how):** none yet
- **Next step:** [fill in]
