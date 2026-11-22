# PROGRESS

One entry per session, newest first. Claude Code reads the "Next step" line at the start of each session.

**Next step:** write the generator itself — `sim/run.py` producing one store-day of POS CSV exports
and cooler readings, with a separate labelled-incident file as the answer key (catch-up item 2).
The data parameters it needs are fitted and committed in `sim/profiles/`.

---

## Sun Nov 22, 2026 — catch-up item 2 (in progress): the simulator's data foundation

### Built

- `sim/profiles/inspect_online_retail.py` — profiles the UCI Online Retail II dataset: structure,
  a measured defect catalogue, and candidate distributions.
- `sim/profiles/fit_arrival_curve.py` — fits a 24-bin within-day arrival curve from City of
  Melbourne pedestrian counts, weekday and weekend.
- `sim/profiles/*.profile.json` — the fitted aggregates, 2.5–2.8 KB each, each carrying a
  provenance block (source, URL, licence, attribution, rows used, date range, known limitations).
- ADR 003 — real data for shape and timing, synthetic incidents for the answer key.
- A Python virtual environment (`.venv`, git-ignored) with pandas and openpyxl.

### Numbers measured (and how)

**UCI Online Retail II** — 1,067,371 rows, 604 days, 2009-12-01 → 2011-12-09.
Downloaded zip SHA-256 `572e36277c2390fbfde10664750731e0a86f55e33470d91919085f0408e67bfb`.

| Measurement | Value |
| --- | --- |
| Timestamp resolution | **minute**, not second (60 distinct minute values, 1 distinct second value) |
| Missing `Customer ID` | **22.767 %** (243,007 rows) |
| Negative `Quantity` | **2.150 %** (22,950) |
| Cancellation invoices (`C`-prefixed) | **1.826 %** (19,494) |
| Exact duplicate rows | **1.137 %** (12,133) |
| Non-positive `Price` | 0.582 % (6,207) |
| Blank/missing `Description` | 0.411 % (4,382) |
| Non-numeric `StockCode` | 0.571 % (6,094) — `POST`, `DOT`, `M`, `BANK CHARGES`, `ADJUST`, `AMAZONFEE` |
| Lines per invoice (clean rows) | mean **26.0**, median 16, p90 53, p99 202, max 1350 |
| Unit price | mean 4.08, median 2.10, p99 18.00 |
| Hour-of-day shape | single peak at 12:00, nothing before 07:00 or after 20:00 |

**City of Melbourne Pedestrian Counting System** — CC BY 4.0, confirmed from the portal API.
Exported 81,763 rows for 4 sensors, 2024-11-23 → 2026-11-22 (the dataset is a rolling two-year
window, not "since 2009" as its description implies). CSV SHA-256
`c14593ad3cd24553870455c81e9ef894fa42de96ec2569ff1f6de94d97cb2668`.

| Curve (share of a day's footfall) | Busiest hours | Shape |
| --- | --- | --- |
| Retail sensors, weekday | 13:00, 17:00, 12:00 | broad 11:00–19:00 plateau |
| Retail sensors, weekend | 15:00, 14:00, 13:00 | later, flatter, higher overnight |
| Station sensor, weekday (**contrast, unused**) | 17:00 (12.3 %), 08:00 (10.0 %) | commuter double-spike with a midday dip |

### Learned

- **Two of my own assumptions were refuted by measurement.** Online Retail II's hourly curve being
  office-hours B2B was predicted and confirmed; its baskets averaging 26 lines (wholesale, not
  retail) was *not* predicted and killed the original plan to take basket size from it.
- **Sensor selection dominates the arrival curve.** Retail-strip sensors and a train station give
  opposite shapes. Averaging all 97 sensors would have blended them silently. The station curve is
  kept in the profile, marked unused, so the choice is auditable.
- **The best thing real data gave us was defects we would not have invented.** 2.15 % of rows have
  negative quantities because returns are legitimate business events — an obvious "quantity must be
  positive" validation rule would quarantine 2 % of real sales. You cannot separate bad data from
  unusual-but-valid data without domain knowledge.
- Merging the candidate datasets is impossible, not merely unwise: they share no join key. ADR 003
  records why, and why a generator needs distributions rather than rows.

### Broke, and how I fixed it

1. **Instacart 2017 is withdrawn.** Its dataset page returns **404** and its S3 object **403**. Its
   licence requires citing that page, so it cannot be used honestly, and a third-party re-upload
   would mean relying on someone else's licence claim. Replaced with City of Melbourne pedestrian
   counts — same CC BY 4.0 licence class, and arguably a better proxy, since it measures people
   walking past shops rather than clicking "order".
2. **Parquet cache failed** — no `pyarrow`/`fastparquet`. Switched the cache to CSV rather than add
   a 40 MB dependency used for nothing else; the cache is also inspectable that way.
3. **Guessed a sensor meaning.** I was about to treat `Bou292_T` as Bourke Street from the
   abbreviation. Checked the sensor-locations dataset instead: it is indeed Bourke Street Mall, but
   `FliS_T` turned out to be *train-station ticket barriers* and `RMIT_T` a university building,
   both of which would have poisoned the curve.
4. **A pandas deprecation warning** (`Series.dt.dayofweek`). Fixed to `day_of_week`; the fitting
   scripts now run warning-free.

### Pending

- **dunnhumby "The Complete Journey"** registration form, for real in-store grocery basket sizes —
  the one parameter no source we have can supply. Until it arrives, basket size is an explicitly
  flagged modelling assumption, not a measured number.
- Docker Desktop memory still ~4.1 GB; raise to 6–8 GB before item 4 adds Kafka.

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
