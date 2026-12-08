# Concepts

The ideas this repository relies on, in plain language first, then the technical term, with a
Python equivalent where it helps. One short section per concept.

---

## Part 1 — C#, .NET and this repository

### How C# and .NET fit together

**C#** is the language you write. **.NET** is everything underneath: the engine that runs the
compiled program (the *runtime*), the standard library, and the `dotnet` command-line tool.
C# is to .NET roughly what Python-the-language is to CPython-plus-its-standard-library.

### Is a `.cs` file the same idea as a `.py` file?

As "the file you type code into", yes. One difference shapes everything else:

| | Python | C# |
| --- | --- | --- |
| You write | `app.py` | `App.cs` |
| To run it | `python app.py`, straight from source | `dotnet build` **must** compile it first |
| That produces | `__pycache__/*.pyc`, a side effect | `EdgeAgent.dll` — an artifact you ship |
| Mistakes surface | mostly when the line executes | at **build** time, before anything runs |
| Typing | optional hints, unenforced | enforced by the compiler; it refuses to build |

Row 3 is why containers suit this project: we ship the compiled `.dll`, not the source. Row 4 is
why this repo treats warnings as errors — in Python a typo in a rarely-taken branch ships to
production; here the build refuses.

Three more mappings:

- **Namespace** ≈ a Python package path. The file name need not match the class name.
- **Assembly** (`.dll`) ≈ a built wheel. One project compiles to one assembly.
- **NuGet** ≈ PyPI. `dotnet restore` ≈ `pip install -r requirements.txt`. Packages land in a
  shared cache (`~/.nuget/packages`), so there is no `venv` equivalent — isolation comes from each
  project declaring its own versions.

### What `src/` and `tests/` actually are

Plain folders, near-universal convention. **`src/`** holds code that ships to a customer;
**`tests/`** holds code that only runs on our machine or in CI.

The split is a safety boundary. The test project can reference the agent but never the reverse;
`tests/` sets `IsPackable=false` so it can never be published; and the Dockerfile copies **only**
`src/EdgeAgent/`, so test code physically cannot reach a store. Python's equivalent is the `src/`
layout with `pyproject.toml` and a sibling `tests/`.

### The build files, and why each exists

| File | What it is | Python-ish equivalent |
| --- | --- | --- |
| `StoreBridge.slnx` | The **solution**: which projects belong to this repo, so one `dotnet test` at the root builds and runs everything. `.slnx` is .NET 10's XML format; older projects use `.sln`. | a uv/Poetry workspace manifest |
| `Directory.Build.props` | Settings applied automatically to **every** project in this folder and below. | a shared `[tool.*]` section in `pyproject.toml` |
| `src/EdgeAgent/EdgeAgent.csproj` | One project's identity and package list. | `pyproject.toml` for one package |
| `global.json` | Repo-level settings for the `dotnet` tool itself. Ours selects the test runner. | `.python-version` |
| `obj/`, `bin/` | Generated build state and output. Never committed. | `__pycache__/`, `build/`, `dist/` |

What `Directory.Build.props` sets:

| Setting | Plain meaning | Why |
| --- | --- | --- |
| `TargetFramework net10.0` | which .NET to build for | one place, not per project |
| `Nullable enable` | the compiler tracks which values could be absent and warns when you ignore it | removes the most common crash class in C# |
| `ImplicitUsings enable` | common imports are automatic | less boilerplate |
| `TreatWarningsAsErrors true` | any compiler complaint fails the build | our promise is "never lose an event"; "I'll fix that warning later" is how silent bugs ship |
| `InvariantGlobalization true` | don't load the OS's language/culture data | no ICU library in the container, and dates and decimals parse identically on a laptop, in CI and in a store. Trade-off: locale-specific display formatting must be explicit, which is correct anyway |

### `Program.cs` and the host

The entry point — the first code that runs, ≈ Python's `if __name__ == "__main__":`. About ten
meaningful lines, all of which *wire things together* rather than do work:

1. Build a **host** — a manager object owning logging, configuration, startup, shutdown and the
   catalogue of available services. The host is why this file stays short.
2. Read the `EdgeAgent` configuration section into a settings object **and validate it before
   startup**, so a bad value stops the program at boot instead of leaving a silently dead agent in
   a store.
3. Register the real system clock.
4. Register the worker loop as a background service.
5. Run.

### Dependency injection

Step 3 looks pointless and is the most important line in the file. The worker does not reach out
and grab a clock; the clock is **handed to** it. Anything a component needs is passed in, not
fetched. Python's equivalent is passing `clock=` into a function instead of calling
`datetime.now()` inside it.

The payoff is immediate: tests hand the worker a *fake* clock, so behaviour that takes 90 seconds
in production verifies in about 25 milliseconds.

### Options and configuration binding

`EdgeAgentOptions` is a small class holding settings (`HeartbeatSeconds`) with a rule attached
(`[Range(1, 3600)]`), checked at startup. ≈ a `pydantic-settings` class.

Sources layer, later overriding earlier: `appsettings.json` (defaults, committed, **never
secrets**) → `appsettings.{Environment}.json` (none here: the template's Development file only
repeated the defaults, so it went) → **environment variables**.

That third layer is how `-e EdgeAgent__HeartbeatSeconds=2` changed the interval inside a running
container with no rebuild. The double underscore expresses nesting: section `EdgeAgent`, key
`HeartbeatSeconds`.

### Worker Service and `BackgroundService`

A **Worker Service** is a .NET program with no user interface that just runs. `BackgroundService`
is the base class for one long-running job inside it: implement `ExecuteAsync`, and the host starts
it at boot and asks it to stop at shutdown. ≈ a `while True:` daemon under systemd, except the host
hands you a **cancellation token** — a flag meaning "please stop now" — so shutdown is cooperative
rather than a kill.

### Why a heartbeat?

A message saying only "I am alive", sent on a fixed interval. It exists because **silence is
ambiguous.**

If the cloud has received nothing from store 42 for three hours, the store was quiet, or the agent
crashed, or the broadband died, or the back-office PC was switched off. Those look identical from
the cloud and need opposite responses. A heartbeat removes the ambiguity: *expected* traffic that
stops is a detectable event, absent traffic is not. The dashboard's "last seen 4 minutes ago" comes
from this.

Real-life version: a shop's alarm panel phones the monitoring company on a schedule even when
nothing is wrong. A missed check-in is itself the alert — which is why cutting the phone line does
not defeat it.

It is also the right *first* thing to build: it exercises the whole chain (process starts, config
is read, logging works, shutdown is clean) with no connectors or database to go wrong, and the same
loop is what later items extend.

### How this skeleton supports the next items

The worker is deliberately a *shape*, not a toy:

| Later item | Where it goes | What already works for it |
| --- | --- | --- |
| **3. File-drop connector** | a service registered in `Program.cs`, called from the worker loop | the loop, the injected clock, logging, the configuration pattern for the watched folder |
| **3. Mapping + quarantine** | services the connector calls | the options/validation pattern, so a bad mapping config fails at startup rather than mid-shift |
| **4. SQLite outbox** | a service the connector writes to, drained by the loop | graceful shutdown — an outbox is only safe if the process stops *between* units of work |
| **4. "kill mid-send" chaos test** | run against the container | a container that stops cleanly, and an entry point that is PID 1 so signals reach it |

Item 4's whole guarantee ("nothing lost or duplicated") depends on the shutdown behaviour proven in
item 1. That is why the exit code was the "done when" test and not a detail.

### Testable time: `TimeProvider`

.NET's injectable clock. `PeriodicTimer(interval, timeProvider)` takes it, so a `FakeTimeProvider`
lets a test say "pretend 30 seconds passed" and the loop ticks immediately. ≈ `freezegun`, or
passing a `clock` callable.

**The bug this found.** The first version logged "EdgeAgent started" *before* creating the timer.
Advancing a fake clock while no timer is registered is a **silent no-op**, so the test advanced
time into the void and saw zero heartbeats. The fix went into the *production* code, not the test:
arm the timer first, then log — which also makes that log line truthfully mean "now ticking". The
test uses it as its starting barrier.

The general lesson: when a test fails, first ask whether the test is wrong or the code is. It would
have been easy, and wrong, to paper over this with a sleep in the test.

### xUnit v2 vs v3, and the Microsoft Testing Platform

**xUnit** is the test framework, ≈ `pytest`. The naming is genuinely confusing: the third
generation ships as a package called `xunit.v3` whose version number is `4.x`, while the older line
is a package called `xunit` at `2.x`. The .NET 10 SDK template still generates the v2 setup.

v3 test projects are **standalone executables** — the built assembly runs the tests itself instead
of being loaded by a separate runner. That is the Microsoft Testing Platform (MTP) model, selected
in `global.json`:

```json
{ "test": { "runner": "Microsoft.Testing.Platform" } }
```

Migrating cost three package references and no test-code changes: `[Fact]`, `Assert` and
`FakeTimeProvider` are source-compatible between the two.

---

### C# met in the POS parser, with the Python equivalent

| C# | Python | Why it is used here |
| --- | --- | --- |
| `record PosLine(...)` | `@dataclass(frozen=True)` | A value that cannot change after it is built |
| `string?` | `Optional[str]` | The compiler warns wherever a null is not handled |
| `decimal` | `decimal.Decimal` | Money must add up exactly; `double` cannot store 0.1 |
| `int.TryParse(s, out var n)` | `try: n = int(s)` / `except ValueError` | Bad input is expected, so no exception |
| `CultureInfo.InvariantCulture` | parsing that ignores the machine's locale | `3,27` must never mean 3.27 |
| `using var parser = ...;` | `with ... as parser:` | The file is closed at the end of the block |
| `static class PosCsvParser` | a module of plain functions | No state to keep between calls |
| `TimeZoneInfo` | `zoneinfo.ZoneInfo` | Store-local time to UTC, including the daylight-saving gap |
| `[Theory]` + `[InlineData(...)]` | `@pytest.mark.parametrize` | One test, many inputs |

**Idempotency key:** a name for an event computed from what it *is*, so sending it twice is
harmless; the receiver keeps the first and ignores repeats. Ours hashes the sale's content, never
the file name, so a resent file produces the same keys.

### C# met in the file-drop connector

| C# | Python | Why it is used here |
| --- | --- | --- |
| `enum Readiness { NotReady, Ready, ... }` | `class Readiness(enum.Enum)` | A fixed set of outcomes the compiler can check |
| `interface IRecordSink<T>` | `typing.Protocol` | The connector needs "something that stores"; tests pass a fake, item 4 the outbox |
| `x switch { A => ..., B => ... }` | `match x:` returning a value | One line per readiness; a missing case is caught |
| `if (d.TryGetValue(k, out var v))` | `v = d.get(k)` then `if v is not None` | Look up without an exception |
| `if (f() is { } v)` | `if (v := f()) is not None:` | Test and name a result in one step |
| `catch (Exception e) when (...)` | `except (OSError, PermissionError) as e:` | Catch only the failures we can handle |
| `record with { Field = x }` | `dataclasses.replace(r, field=x)` | A copy with one field changed |
| `IDisposable` + `using` | `with open(...)` | Files are closed and unlocked on every path |
| `FileShare.None` | an exclusive `fcntl.flock` | One agent per ledger; a second fails at startup |
| `Flush(flushToDisk: true)` | `f.flush(); os.fsync(f.fileno())` | On disk, not just in memory, before we say "done" |
| `services.AddEdgeAgent(config)` | a helper taking the container first | An *extension method*: wiring kept out of `Program.cs` |
| `.Validate(...).ValidateOnStart()` | pydantic validators run at import | A wrong setting stops startup with a clear message |
| `FileDropConnector<T>` | `class FileDropConnector(Generic[T])` | One connector class for every feed; `T` is the record type, checked by the compiler |
| `delegate CsvParseResult<T> FileParser<T>(...)` | `Callable[[IO, str], ParseResult[T]]` | Each feed passes in its parser as a function |
| `where TOptions : FileDropOptions` | `TypeVar("T", bound=FileDropOptions)` | A generic that only accepts feed settings |
| `IEnumerable<IConnector>` in a constructor | a list of every registered plugin | The container hands the Worker all connectors |
| `AddKeyedSingleton(key, ...)` | a dict of singletons by name | Each feed gets its own ledger and store |

## Part 2 — Containers

### Docker daemon, image, container

Three words used interchangeably that should not be:

- The **daemon** (or *engine*) is a background program that actually builds and runs containers.
  "Docker Desktop is running" means the daemon is up. The `docker` command is only a **client**
  sending requests to it — which is why every command fails with "cannot connect to the Docker
  daemon" when Docker Desktop is closed. ≈ `postgres` the server versus `psql` the client.
- An **image** is a read-only, layered filesystem snapshot plus the command to run. ≈ a built
  wheel. Images do not run.
- A **container** is one running instance of an image, with its own processes, filesystem and
  network. Many containers can come from one image, each starting from the image's pristine state.

Why bother: the image carries its own OS libraries and .NET runtime, so "it worked on my laptop"
and "it works on the shop's back-office PC" become the same statement.

### Why Linux and Ubuntu, when the simulator is Python and the laptop is a Mac?

Four separate things, easy to conflate:

1. **Your laptop** is macOS on Apple Silicon. Unchanged — nothing installed beyond .NET and Docker
   Desktop.
2. **The container** has its own tiny Linux filesystem inside it, here Ubuntu 24.04 LTS (verified
   by reading `/etc/os-release` from inside the built image, not assumed). Essentially all server
   containers are Linux, because that is what servers run. Docker Desktop hosts them in a small
   Linux virtual machine, which is why `docker version` reports the server as `linux/arm64` while
   the laptop is macOS.
3. **The .NET program** is cross-platform: the same `.cs` files run on macOS for development and on
   Linux in the container.
4. **The Python simulator** is a separate program standing in for the customer's own systems. It
   produces the CSV files and sensor messages the agent consumes, and shares no language or process
   with it. See ADR 003 for why that separation is deliberate.

So nothing about Linux needs installing. Choosing *which* Linux goes in the image is a real
decision, recorded in ADR 001.

### Multi-stage builds

One `Dockerfile`, two `FROM` lines. The first stage uses the big **SDK** image (compilers, NuGet,
our source) to produce a published folder. The second starts fresh from the small **runtime** image
and copies *only* that folder; everything else is discarded. ≈ building a wheel in one image and
`pip install`-ing it into a slim one.

Measured: the SDK base image is 337 MB compressed, the runtime base 83 MB — about 254 MB less to
download per store, plus no compiler and no source code on a shop PC.

The ordering matters as much. We copy the `.csproj` and run `dotnet restore` *before* copying
source, so editing a `.cs` file no longer invalidates the restore layer. ≈ `COPY requirements.txt`
before `COPY .`.

### Non-root containers

Microsoft's base images ship a non-root user `app` and expose its id as `$APP_UID`; `USER
$APP_UID` switches to it. Verified by running `id` inside the image: `uid=1654(app)`.

If the container is ever compromised the process is not root and cannot write outside what we gave
it — and it surfaces "this only worked because it was root" bugs on a laptop instead of at a
customer site.

### `.dockerignore`

Like `.gitignore`, but for what Docker may *see* when building. It keeps the build context small
and makes it impossible for `private/`, `.env` or a local database to be baked into an image layer
by accident. The `COPY` lines choose what enters the image; `.dockerignore` is the safety net
underneath them.

### SIGTERM and graceful shutdown

**Signals** are short messages the OS sends a process. `docker stop` sends **SIGTERM** ("please
finish and exit"), waits ten seconds, then sends **SIGKILL** ("stop now", which cannot be caught).

.NET's host listens for SIGTERM and cancels the worker's cancellation token, so the loop exits,
logs a summary and returns. ≈ `signal.signal(signal.SIGTERM, handler)`.

Two details make it work, both easy to get wrong:

- `ENTRYPOINT ["dotnet", "EdgeAgent.dll"]` in **exec form** (a JSON array) makes the app PID 1, so
  the signal reaches it. Shell form (`ENTRYPOINT dotnet EdgeAgent.dll`) wraps it in `/bin/sh`,
  which does not forward signals — the app never hears SIGTERM and is SIGKILLed ten seconds later.
- The worker catches `OperationCanceledException` instead of letting it escape, so cancellation is
  a normal ending rather than a crash.

Reading the exit code is the actual test:

| Exit code | Means |
| --- | --- |
| `0` | clean, intentional shutdown — what we want |
| `143` | `128 + 15`, killed by SIGTERM — the process did not handle it |
| `137` | `128 + 9`, killed by SIGKILL — it ignored SIGTERM for the full ten seconds |

We measured `0`, in well under a second. We also saw `143` by accident when a mistyped command
stopped the container 91 ms after launch, before the host had installed its handler.

This matters beyond tidiness: at item 4 the agent holds unsent events in a SQLite outbox, and
"nothing lost or duplicated" is only achievable if the process stops *between* units of work. A
process SIGKILLed mid-write is how you corrupt an outbox.

### Bind mounts, named volumes, and `:ro`

A **bind mount** shows a folder from the host inside the container (`./data/out/feeds:/feeds`);
adding `:ro` makes it read-only, even for root. A **named volume** is storage Docker manages
(`agent-state:/var/lib/storebridge`); it survives restarts and rebuilds and behaves the same on any
host. A fresh named volume copies the owner of the folder it is mounted over, which is why the
Dockerfile creates the state folder owned by the app user. Python analogy: a bind mount is reading
someone else's directory; a volume is the app's own data directory.

### Locking a container down

`read_only: true` makes the image's own files unwritable; `tmpfs: /tmp` gives a small in-memory
scratch area. `cap_drop: [ALL]` removes Linux *capabilities*, the slices of root power (changing
file owners, binding low ports) a process might otherwise have. `no-new-privileges` stops a process
gaining privileges later, for example through a setuid program. No `ports:` means nothing outside
can connect in. Each is checked by `tools/docker_check.py`, and each check was seen failing.

**PID 1.** The first process in a container is PID 1, and Linux ignores any signal PID 1 has no
handler for. .NET ends a crashed process with SIGABRT, which it does not handle, so the agent as
PID 1 could not crash: a refused start spun at 100% CPU, still "running". `init: true` makes
Docker's tiny init (tini) PID 1: it runs the agent as its child, passes on `docker stop`'s SIGTERM,
and exits when the agent does, with its exit code (134 = 128 + SIGABRT's number, 6).

### Compose

`compose.yaml` describes the containers, their settings, mounts and volumes in one reviewed file;
`docker compose up --build` builds and starts them, `docker compose exec` runs a command inside,
`docker compose down -v` removes them and their volumes. Item 4 adds Kafka to the same file.

---

## Part 3 — Git

### The stages: working tree, staging, commit, push, pull request

| Stage | What it is | Command |
| --- | --- | --- |
| **Working tree** | your files as they are on disk right now | just editing |
| **Staging area** (the *index*) | a tray holding exactly the changes that go into the next snapshot | `git add <path>` |
| **Commit** | a permanent, timestamped snapshot of the tray with a message saying *why*. Lives only on your machine | `git commit -m "..."` |
| **Push** | uploading commits to a server, so they exist somewhere other than your laptop | `git push` |
| **Pull request** | not a Git concept — a *hosting-platform* feature. "Here is a branch; please review and merge" | `gh pr create` |

### Why the staging area is important

It exists because **what you changed and what you want to record are different things.**

A real moment from this project: while fixing the timer-ordering bug there were four kinds of change
in the working tree at once — the fix in `Worker.cs`, the test that proves it, a throwaway
`Probe.cs` written only to isolate the problem, and a diagnostic `Console.WriteLine`. Without
staging the only options are "commit all four" or "commit nothing". With it you stage the fix and
the test, commit that as one explainable change, and delete the scrap.

What it buys:

1. **Commits that mean one thing**, so the history explains itself later.
2. **A deliberate review step.** `git status` before `git commit` is the last checkpoint where a
   `.env`, a credential or a private note can be caught. Once committed it is in the history
   permanently, even if a later commit deletes it.
3. **Partial commits of one file** (`git add -p`), when a file holds two unrelated edits.
4. **A stable snapshot to compare against**: `git diff` shows unstaged work, `git diff --staged`
   shows what is about to be committed.

### Author identity, and the `noreply` option

Every commit records an **author** (who wrote it) and a **committer** (who applied it); normally
both are you. Git reads `user.name` and `user.email`, and when those are unset it invents one from
your OS account and hostname — a plausible-looking address that is not real.

Two consequences. A hosting platform links a commit to your profile by matching its email to a
verified address on your account, so a wrong email means the commit shows as an unknown author and
does not count toward your contribution graph. And **commit emails in a public repository are
permanently public**, and are routinely scraped.

Hence the private `noreply` address, `<id>+<username>@users.noreply.github.com`. Commits made with
it still link to your profile and still count, while your real address never appears. Set it with
`git config user.email` per repository, or `--global` for all.

### Does a busy history look bad?

Commit count and frequency are irrelevant; **legibility** is everything. What reads badly: messages
like `fix`, `fix2`, `update`; one enormous commit holding a week of unrelated work; committed
secrets or build output; tests that do not pass. Experimental commits are fine — "I tried the
fake-clock approach, it exposed an ordering bug, here is the fix" is a better story than a
suspiciously clean history.

---

## Part 4 — Data

### Why we did not merge the datasets

The instinct with several datasets is to clean, deduplicate and merge them into one richer table.
That is right for a **modelling** problem, where more rows help. It is wrong here.

**A join requires a key** — a column identifying the same thing in both tables: the same customer,
product, store or instant. Our sources share none. One is a UK online gift wholesaler's invoice
lines; another was US grocery *delivery* orders with hour-only timestamps and no prices; a third is
a household panel whose dates are day *numbers*. A merged row would be simultaneously a UK
wholesale invoice and a US delivery — a record corresponding to nothing that ever happened. And
deduplication needs an identity to deduplicate against.

**We also do not need rows.** We need a **generator**: something producing a store-day on demand,
with faults injected at known times so we can score our alerts. A generator is configured by
*distributions* — "what share of the day's shoppers arrive at 14:00", "how much does an item cost"
— not by examples. So the right operation is "fit each parameter from the one source actually valid
for it", which is what `sim/profiles/` does.

### Why the incidents are synthetic even though the data is real

Measuring an alerting system means comparing what it fired against **what was actually wrong** —
precision (of the alerts raised, how many were real) and recall (of the real problems, how many were
caught). That needs an answer key.

No public dataset has one. So faults are injected by the simulator and are therefore labelled by
construction: we know exactly when the cooler went warm because we decided. Deriving "incidents"
from anomalies in real data would mean grading our rules against labels we had *guessed* — the
simulator marking its own homework in disguise.

Analogy: a flight simulator. The aerodynamics come from measurements of real aircraft; the engine
fire happens when the instructor presses a button. You cannot certify a pilot by waiting for a real
emergency.

### Provenance, and what belongs in git

Raw downloads never enter the repository. `data/raw/` is git-ignored and holds about 1 GB. What
*is* committed is `sim/profiles/*.profile.json` — a few kilobytes each — holding the fitted
parameters plus a **provenance block**: source name, URL, licence, attribution string, rows used,
date range, and known limitations.

Licensing: publishing derived aggregates with credit is permitted, while republishing someone's
bulk dataset is a separate question. Reviewability: a 2.5 KB JSON file can be read in a diff, a
44 MB spreadsheet cannot. Honesty: the provenance block is what lets any number here be traced to
its source or identified as an assumption.

### Proxies, and replacing them

The first arrival curve came from **street footfall near shops**: a proxy for checkouts, and named
as one in its profile. It peaked at 13:00. Real grocery receipts (dunnhumby) peak at 17:00, after
work. A proxy is a placeholder until a direct measurement exists; the profile should say which one
you have.

### Where a licence can bite: share-alike

Not all "open" licences behave the same way, and the difference decides what we can commit.

- **CC BY 4.0** (UCI Online Retail II): use and adapt freely, credit the source. Our fitted
  profiles are fine.
- **ODbL** (Open Database License, used by Open Food Facts): adds **share-alike**. A derivative
  *database* must be released under ODbL too. Extracting a list of real product names into
  `sim/profiles/` would arguably create one, which would mean a second licence inside the repo.
- **Registration-gated terms** (dunnhumby Source Files): research, personal or non-commercial use,
  and the data is not redistributable. Counts with attribution are fine; the data stays on disk.

The practical rule: check the licence *before* downloading, and record it in the profile's
provenance block, not in someone's memory.

### Sample the histogram, or fit a curve?

A fitted curve (a lognormal, say) is two numbers that roughly match the data. A **measured
histogram** is the counts themselves: how many baskets had 1 line, 2 lines, and so on. If you have
the histogram and only need to sample, use it: it is exact by construction. A lognormal fitted to
dunnhumby's baskets missed the 99th percentile by 27%. Python: `random.choices(values, cum_weights=...)`.

### Testing the tests

A test proves little until you have seen it fail.

- **Mutation testing:** put a plausible bug in on purpose and check that a test goes red. It found
  a test reading its target from the constant it checked, and one whose band let its own bug pass.
- **Run it on many seeds:** correct code should pass every seed (no false alarms) and the bug
  should fail every seed (no misses). The negative-quantity test scores 0/20 and 20/20.

### Percentiles and percentage points

**p90**, the 90th percentile, is the value 90% of the data sits at or below; the median is p50.
A **percentage point (pp)** is the plain difference between two percentages: 2% to 3% is 1 pp,
which is also a 50% relative increase.

## Part 5 — Integrating with store systems

### When is a dropped file finished?

The writer never says. From outside we can only see size, modified time and content, so the agent
waits until size and time stop changing for a while (the **settle time**) **and** the file ends with
a newline. A row cut inside its last field can still have the right number of fields (`United Kin`),
so the newline rule is what stops a wrong value being accepted. Only a writer signal (write
`file.tmp`, then rename) makes it certain. ADR 006.

### Things in a folder that are not files

A **symbolic link** points elsewhere, possibly at the answer key, so it is refused. A **named pipe**
(`mkfifo`) looks like an empty file to .NET, but opening it blocks until something writes to it,
which would freeze the agent; so zero-byte entries are never opened. Measured on this Mac.

### Ledger, fingerprint, idempotency key: three different jobs

The **ledger** remembers which files were dealt with, to save work. The **fingerprint** (SHA-256 of
the bytes) spots the same file under a new name. The **idempotency key** on each line is what
actually prevents double counting. So when the ledger is unsure, it forgets and re-reads.

### Append-only logs and `fsync`

Appending a line never touches what is already written, so a crash can damage only the last line;
rewriting a file can lose all of it. Databases rely on the same idea (a write-ahead log). `fsync`
asks the operating system to put the bytes on the disk, not just in memory. A unit test cannot see
the disk, so crash durability is tested by killing the process (item 4: the real run's `SIGKILL`).

### Fail fast at startup

A wrong time zone or a missing mount is checked when the agent starts, so it stops with a clear
message at installation time rather than failing quietly on the first file at 03:00.

### Sensor data: an extreme value is news, not noise

For a till, a strange row is suspect. For a sensor, a strange value is often the event itself: a
cooler at 22 °C is what the alert rule must see. So the sensor parser quarantines only what cannot
be a reading (no number, no time zone, another store's ID) and passes every real reading on.
Duplicates differ too: two identical POS rows can be two items, but one sensor gives one value per
moment, so an identical row is the same reading and gets the same key. ADR 008.

### Two times that are "equal" but not the same

`12:00+01:00` and `11:00Z` are the same instant, and .NET's `DateTimeOffset` equality says they are
equal. A test that checks a time "was converted to UTC" by comparing with a UTC value therefore
passes without any conversion; it must check the offset too. A mutation found this.

### Invisible characters in source code

The byte-order mark (U+FEFF) is invisible in an editor. Typed into code as the character itself,
nobody reviewing can see it; written as the escape `'\uFEFF'`, everyone can. Prefer escapes for any
invisible or look-alike character.

### A file that grows: store only what is new

A cooler log gains a row a minute. Re-storing the whole file each time stores 1 + 2 + … + n rows:
60 passes stored 1,830 readings instead of 119 (ADR 009, measured by a test). The ledger now keeps
a fingerprint of the part already stored; if the file still starts with exactly those bytes, only
the new rows (and the last old one, which appended bytes can still change) are stored.

### Calling a vendor's REST API (item 3e, ADR 010)

- **Client-credentials token** (OAuth 2.0): the agent trades its client ID and secret for a
  short-lived bearer token, sent on every request. Renew a little early; on a 401, renew once and
  retry once; a second 401 means the credentials are wrong, so stop. Python: `requests` with an
  `AuthBase` that refreshes.
- **Retries with backoff and jitter**: wait 2 s, then about 4, then about 8, each with some random
  spread, so a thousand stores do not all retry in the same second. A 429's `Retry-After` says how
  long to wait; honour it. Add a per-attempt timeout, a total timeout, and a circuit breaker (stop
  calling a service that keeps failing, for a few seconds). Python: `tenacity`, or `urllib3.Retry`.
- **Incremental sync**: remember the latest `updated_at` stored (the *watermark*, on the API's
  clock, never ours) and next time ask "changed since then", minus a few minutes for late writes.
  The overlap comes back twice; the idempotency keys recognise it.
- **Keyset paging** beats offset paging: "after (09:12, SH-002)" points at a place in the data that
  an edit cannot move; "page 3" shifts when a row is added on page 1.
- **Bulkhead**: one slow source must never stall the others, as compartments keep one leak from
  sinking a ship. The Worker skips a connector still busy from an earlier tick.

| C# | What it is | Python equivalent |
| --- | --- | --- |
| `async Task F()` / `await` | a method that can pause while it waits on I/O | `async def` / `await` |
| `DelegatingHandler` | a step in an HttpClient's request pipeline (auth, retries) | an `httpx` transport wrapper |
| `IHttpClientFactory` | hands out HttpClients with their pipelines, reusing connections | a shared `requests.Session` |
| `class BearerTokenHandler(SchedulingTokens tokens)` | a primary constructor: the parameter is in scope in the whole class | `__init__` storing `self.tokens` |
| `ref (DateTimeOffset, string)? last` | the method may change the caller's variable | return the new value instead |

### Bugs only the real run found

Two faults passed every unit test and appeared the first time the real agent ran against the real
mock API: the retry-settings overload throws when its configuration section is missing (the tests
always supplied one), and polling connectors in turn let a backing-off API stop the till files. Unit
tests check the parts; a run of the whole thing checks the assumptions between them.

So the real run became a check, not a printout: pass/fail checks (19 now), and a CI job. Making it
one taught three more things:

- **A refused connection and a quiet one are different outages.** A crashed server refuses at once.
  A dropped Wi-Fi link accepts nothing and answers nothing, so only timeouts end the wait. The run
  simulates the quiet kind: a socket that listens and never replies.
- **Count errors, not just failures.** One outage logged four errors, because the retry library logs
  every timeout as an error. Someone reading the store's log, or an alert counting errors, would
  see four problems for one. A retried timeout is a warning; the failed poll is the error.
- **Break the check, not only the code.** With the stalling bug put back, the "till still read
  during the hang" check passed: the file had been dropped before the hang began. Now it is dropped
  once a poll is visibly stuck, and the stalled agent fails. Wait for events, not fixed sleeps, so
  a slower CI machine cannot pass or fail by luck.

### The outbox: one SQLite file, one transaction per read (item 4a, ADR 011)

- **SQLite, not a database server, on the store PC.** SQLite is a library: one program's data in
  one file on its own disk. Its docs say it "does not compete with client/server databases. SQLite
  competes with fopen()" (opening a file). A server such as PostgreSQL is for many programs writing
  over a network at once: the cloud side (item 5). An SQLite file must not sit on a network share,
  where locking is unreliable and the file can be corrupted, or in memory, where a restart loses
  it: the agent asks the operating system what disk its folder is on, and starts only on a fixed
  one. Python: `psutil.disk_partitions()` lists each mount's filesystem.
- **Transaction**: a group of writes saved all together or not at all. A file's rows and its "done"
  mark are one transaction, so a crash cannot leave the rows saved and the file unmarked (it would
  be read again), or the reverse (rows lost for good). Python: `with con:` around the inserts.
- **WAL (write-ahead log)**: SQLite appends changes to a side file, `outbox.db-wal`, and folds them
  into the database later. Readers keep reading while the agent writes, which is how the check
  scripts count rows during a run. The last connection to close folds the log back in.
- **`synchronous=FULL`**: a commit returns only once the log is on the disk. With `NORMAL`, the
  last commits can vanish in a power cut. The agent logs the level SQLite reports, not the one it
  asked for.
- **`ON CONFLICT (key) DO NOTHING`, not `INSERT OR IGNORE`**: both skip a repeated key, but OR
  IGNORE also skips a row that breaks any other rule, and that row would disappear without a trace.
- **A lock file of its own**: SQLite's locks are POSIX locks, which the operating system drops when
  any handle on the same file closes. Locking `outbox.db` through a second handle could quietly
  release SQLite's own locks, so `agent.lock` is a separate file.
- **Schema version** (`PRAGMA user_version`): a number kept in the file. An agent refuses a
  database newer than it knows, rather than misreading it.
- **What a hard kill can and cannot prove.** The real run kills the agent with `SIGKILL` mid-read,
  and the restarted agent loses and repeats nothing. But with the transaction split in two on
  purpose, the real run still passed 3 of 3: no kill landed in the milliseconds between the two
  commits. The unit test, which makes the second write fail, catches it every time.

| C# | What it is | Python equivalent |
| --- | --- | --- |
| `new SqliteConnection("Data Source=outbox.db")` | opens the database file inside the agent's own process: no server, port or password | `sqlite3.connect("outbox.db")` |
| `Func<string, (string Format, DriveType Kind)>? probeDisk = null` | an optional function parameter: the agent asks the operating system, a test passes its own answer | `probe_disk: Callable[[str], tuple[str, str]] \| None = None` |
| `using var tx = connection.BeginTransaction(); … tx.Commit();` | leaving without `Commit` (an exception) rolls it all back | `with con:` |
| `lock (_gate) { … }` | one thread at a time inside the block | `with lock:` (`threading.Lock()`) |
| `"""…"""` | a raw string literal over several lines, here for SQL | a triple-quoted string |
| `(LedgerEntry Entry, SourceRead<T>? Read)?` | a pair of values, or null | `tuple[LedgerEntry, SourceRead \| None] \| None` |

### Sending to Kafka (item 4b, ADR 011)

- **Kafka**: a shared, append-only log that every store writes to and the cloud reads from. A
  **topic** is one named log (`store-events`), split into **partitions** so several readers can share
  the work. A message's **key** decides its partition: every message keyed `STORE-001` lands in the
  same one, in the order sent. Each message gets an **offset**, its position in the partition.
- **Acknowledgement**: the broker telling the sender "I have it". `acks=all` waits until every
  in-sync copy has it. With one local broker that is one copy; Event Hubs keeps several.
- **Idempotent producer** (`enable.idempotence=true`): the client numbers its messages, so when it
  resends one after a timeout the broker drops the repeat. That covers retries inside the client,
  not the agent crashing after the acknowledgement and before marking the event sent. That case
  sends it again, which is why the cloud also drops repeats by the event's own key: **at least
  once**, with duplicates made harmless.
- **Dead letter**: an event that will never be sent, kept aside with its reason so it never blocks
  the queue behind it, and counted. Here only the agent's own checks decide that (too big for one
  message, not JSON), because an error from Kafka can be about a whole batch, not one event.
- **Backoff with jitter**: after each failure, wait twice as long as before, up to a minute, but a
  random amount between half and all of it. 500 stores that lose the cloud together then do not all
  retry in the same second. Python: `random.uniform(d / 2, d)`.
- **Heap**: Kafka is a Java program, and Java keeps every object in one region, the heap, whose
  size is fixed at start (`-Xmx` the most, `-Xms` the first). The container needs more than the
  heap: the JVM itself (class data, compiled code, thread stacks, network buffers) and the file
  cache of Kafka's log. Measured at a 256 MiB heap: 417–471 MiB in all, so the container's limit is
  768 MiB. Past the limit, Linux first drops file cache, then kills the process. Python grows until
  the operating system refuses; .NET sizes its heap itself.
- **MiB and MB**: 1 MiB (mebibyte) is 1,048,576 bytes (2²⁰); 1 MB (megabyte) is 1,000,000 bytes.
  Docker reports MiB. Kafka's limit for one message is 1,000,000 bytes, about 0.95 MiB.
- **Migrations**: the outbox keeps its version in the file, and each version is one step of SQL
  run in order. A new outbox runs every step, an upgraded agent's older outbox only the steps it
  has not had, so a store PC upgraded from item 4a keeps every event it held. Python: Alembic.
- **Too big for one message: numbered parts.** Kafka never splits a message; one over the limit is
  refused. So the outbox stores big quarantined content as parts "1 of n" with a checksum of the
  whole (the *message sequence* pattern), and the cloud joins them (ADR 012).
- **Publish for one platform**: NuGet packages with native code (SQLite, librdkafka) carry a copy
  for every platform they support, 32 here. `dotnet publish --use-current-runtime` keeps the one
  the image runs on: 567 MB became 366 MB.
- **One bad quote, one row** (ADR 012): read as one stream, a quoted field may run on over lines, so
  a quote that never closes took the rest of the file into one quarantined "row". Read a line at a
  time, it costs that line only.

| C# | What it is | Python equivalent |
| --- | --- | --- |
| `Task.WhenAll(tasks)` | one task that completes when all of them have | `asyncio.gather(*tasks)` |
| `new TaskCompletionSource()` | a task someone else completes later; in tests, a reply that never comes | `asyncio.Future()` |
| `Func<Task> send` | a function that starts an async operation when called | `Callable[[], Awaitable[None]]` |
| `Task.Delay(pause, _time, token)` | waits on an injected clock, so tests move time instead of waiting | `await clock.sleep(pause)` |
| `new Utf8JsonWriter(buffer)` | writes JSON straight to bytes, field by field | `json.dumps(...).encode()` |
| `class PublishException(string message, bool fatal) : Exception(message)` | a primary constructor: the parameters are the fields | `@dataclass class PublishError(Exception)` |

### Taking Kafka away on purpose (item 4c, ADR 011)

- **Two kinds of outage.** A *refused* link: nothing listens, so a connection fails at once and the
  client knows (`docker stop` on the broker). A *quiet* link: something still accepts the
  connection and never answers, so the client finds out only when its own timeout runs out
  (`docker pause`: the broker's processes are frozen, but the operating system still accepts
  connections on its port and takes in what is sent). Dead Wi-Fi behind a working router looks
  like the second, and it is the harder one: every wait must have a limit.
- **The at-least-once window, seen.** While the broker was paused, the agent sent a batch and was
  killed. Kafka woke, found the batch in its socket and wrote it, and nobody heard: in Kafka, never
  marked sent. The restart sent it again. So the cloud will see repeats, and a consumer must keep
  one per key.
- **A repeat must be a copy.** The envelope carries the time the event was *stored*, not sent,
  so both copies are byte for byte the same, and it does not matter which one the consumer keeps.
- **Docker's stop budget.** `docker stop` sends SIGTERM, waits 10 s, then sends SIGKILL. .NET's
  host would wait 30 s for its services, so the sender's own limit (5 s for the batch in flight)
  is what keeps the stop inside Docker's 10. Measured with Kafka paused: 5.1 s.
- **"Flush before you close" is not always right.** Kafka examples flush the producer before
  disposing it. With Kafka gone, a flush waits out its whole timeout; here the events are already
  safe in the outbox, so closing without one loses nothing (mutation R4).

## Part 6 — The cloud service

### PostgreSQL, one row per message, offsets after the commit (items 5a–5c, ADR 013)

- **A driver is not an engine.** Npgsql (Python: psycopg) is the door into one PostgreSQL: it
  speaks the database's network protocol. Spark is a cluster that splits a job too big for one
  machine, and it still writes to PostgreSQL through a driver (PostgreSQL's JDBC driver). How fast
  rows go in depends on PostgreSQL and on how they are sent, not on the driver's name.
- **Kafka's consumer has two switches.** *Store*: which messages count as done. *Commit*: when
  "done" is written to Kafka. By default both are automatic, and "done" means "handed to the
  program", stored or not: a crash after the timer's commit loses the batch. Here the store is
  manual (`StoreOffset` only after PostgreSQL commits) and the commit automatic (every 5 s, and on
  `Close()`). A crash in between re-reads, never skips.
- **The database decides what is new.** The primary key `(store_id, key)` and
  `ON CONFLICT DO NOTHING` make a second insert a no-op, whatever the code above it does. Each
  message's Kafka position (topic, partition, offset) is recorded too, so the service can tell a
  repeat the edge sent (another position, same bytes) from its own re-read (the same position).
- **Row-level security (RLS).** A policy on the table says which rows a role may see; PostgreSQL
  adds it to every query, so a forgotten `WHERE` cannot leak another store. Superusers and a
  table's owner skip it, so the service logs in as neither and refuses to start as either.
  The store is set with `set_config('storebridge.store_id', …, true)`: `true` means "this
  transaction only", so a pooled connection carries no store into the next request.
- **One bad message costs one row.** If PostgreSQL refuses a batch for its data (SQLSTATE class
  22, e.g. `\u0000`, which `jsonb` cannot hold), any message might be the cause. The batch is
  tried again one message per transaction, and only a message refused on its own is rejected.
- **A continuation runs on whoever finishes the task.** After `await Task.Delay(…)`, the code
  carries on on the thread that ended the delay. A test's fake clock ends it on the test's thread,
  so the consumer's loop, which blocks while it reads Kafka, took that thread and never gave it
  back: the tests hung. `await Task.Yield()` at the top of each turn moves it to the thread pool.

| C# | What it is | Python equivalent |
| --- | --- | --- |
| `NpgsqlDataSource.Create(cs)` | a connection pool for one login | `psycopg_pool.ConnectionPool(cs)` |
| `ON CONFLICT (store_id, key) DO NOTHING` | an insert that skips a row whose key exists | the same SQL through psycopg |
| `new JsonDocumentOptions { AllowDuplicateProperties = false }` | refuse JSON that names a property twice | `json.loads(s, object_pairs_hook=…)` raising on repeats |
| `args is ["migrate", .. var rest]` | a list pattern: first item "migrate", the rest in `rest` | `match args: case ["migrate", *rest]:` |
| `await Task.Yield()` | continue later, on the thread pool | `await asyncio.sleep(0)` |
| `readonly record struct BatchOutcome(...)` with `operator +` | a small value type you can add | a frozen `@dataclass` with `__add__` |
| `[GeneratedRegex(@"…")]` | a regex compiled at build time | `re.compile(r"…")` at import |

### The cloud in Compose and in the real run (item 5d, ADR 013)

- **A one-shot container for the schema.** `cloud-migrate` runs `CloudService migrate` with the
  admin password and exits; the service starts only after it exited 0
  (`condition: service_completed_successfully`). The service that runs all day never holds the one
  password that passes row-level security. Same idea as `kafka-init` making the topic.
- **A health check can pass too early.** While PostgreSQL's image sets up a new volume, it runs a
  temporary server on the socket only. `pg_isready` on the socket answers "ready" before the real
  server starts; over TCP (`-h 127.0.0.1`) it waits for the real one.
- **Run as the image's own user from the start.** PostgreSQL's start script begins as root only to
  fix folder owners and switch to `postgres`; started as uid 999 it needs neither, so every Linux
  capability can be dropped.
- **Killed between "stored" and "committed".** The real run kills the cloud service right after its
  first batch: PostgreSQL has rows Kafka has no offsets for. The restart re-reads them, finds their
  Kafka positions already recorded, and stores nothing twice: "read again" must equal stored minus
  committed, exactly.
- **Ask Docker the question you mean.** `docker compose port postgres 5432` prints `:0` for a port
  the image declares and compose does not publish; `docker port <container>` lists only what is
  published, every port at once.

### Alert rules, and scoring them honestly (items 5e–5f, ADR 014)

- **Recall and precision answer different questions.** Recall: of the real faults, how many did
  we catch? Precision: of our alarms, how many were real? A rule that always alarms has 100% recall
  and is useless; that is why both are gated, separately, with F1 (their harmonic mean) reported but
  not trusted alone: it hides which side failed, and here a miss (food at risk) costs more than a
  false alarm (a needless check).
- **A confidence interval says how sure a number is.** 20 of 20 is "at least 84%" with 95%
  confidence (Wilson score interval), not "100%". Wilson, not p ± 1.96·√(p(1−p)/n): that one
  collapses to [1, 1] at 20/20.
- **Tune on some seeds, score on others.** N was picked on seeds 1–5 by a rule written first
  (highest F1, ties to the smaller N), frozen in the shipped config, and only then were seeds 6–25
  generated, with faults the tuning never saw. The held-out run's one false alarm was explained,
  not tuned away: fixing the rule on the test set would make the next score meaningless.
- **Real data shapes the simulator.** The first defrosts lasted 7 minutes; manufacturers' manuals
  say 20–40. With real-length defrosts, N = 15 raised 38 false alarms in the five tuning days; with
  7-minute ones it would have looked perfect, since no defrost stayed warm for 15 minutes.
- **No rows is not no file.** The edge now sends `FileReceived` (counts only) for every file, so a
  half hour without sales is told apart from an export that never came.
- **Event time, not wall-clock time.** The rules judge by the readings' own timestamps; the
  store's clock is its latest event, ignoring any dated in the future, so one wrong till date
  cannot blind the rule.

| SQL / C# | What it is | Python equivalent |
| --- | --- | --- |
| `count(*) FILTER (WHERE NOT warm) OVER (PARTITION BY … ORDER BY at ROWS UNBOUNDED PRECEDING)` | a running count that numbers each warm streak | `itertools.groupby(readings, key=warm)` |
| `generate_series(first, last, interval '30 minutes')` | every expected slot of a day | `pandas.date_range(first, last, freq="30min")` |
| `INSERT … SELECT … ON CONFLICT DO NOTHING` | store what the rule finds; again, nothing new | `INSERT … ON CONFLICT DO NOTHING` through psycopg |

### A defrost-aware rule, and a held-out set used once (ADR 015)

- **A held-out set is spent once you read it.** ADR 014's held-out run showed a blip running into
  a defrost. Changing the rule and scoring it on the same seeds would grade it on its own
  homework, so seeds 6–25 became tuning data and seeds 26–45, with a new fault, were generated
  only after N was picked again.
- **Use the signal the equipment already has.** The cooler's controller knows when it is
  defrosting; shop controllers already hold their own alarm back around a defrost (Carel's d8).
  The rule stops counting while a defrost is reported, but only for 40 minutes, so a defrost that
  never ends (a stuck heater) still alarms: 6 of 6 held out.
- **A fix can leave the headline number alone.** N stayed 45: the false alarms at shorter N are
  power blips, which no defrost signal explains. 0 false alarms in 20 held-out days does not prove
  precision improved on ADR 014's 1 in 20; the intervals overlap.
- **Received is not stored.** A file the edge rejects whole (a till update renamed a column) still
  counts as arrived for the missing-export rule. Rule C alerts on it; rule D on rows quarantined.
- **Check that "the same seeds" really are the same.** All 815 files of seeds 1–25 were compared
  with the committed simulator's output: identical, once the new defrost rows are taken out.

| SQL | What it is | Python equivalent |
| --- | --- | --- |
| `lag(state) OVER (…) … WHERE before IS DISTINCT FROM state` | keep only the rows where a state changes | `[b for a, b in zip(rows, rows[1:]) if a != b]` |
| `least(lead(at) OVER (…), at + interval '40 minutes')` | each defrost's end: the next change, capped (`least` skips a NULL) | `min(x for x in (next_at, at + cap) if x)` |

## Part 7 — The store dashboard

### The store check, the session cookie and the limits (item 6a1, ADR 016)

- **BOLA is the bug to design out.** Broken object-level authorization: the API trusts the store
  in the address, so changing `STORE-001` to `STORE-002` shows another store. Here the store comes
  only from the session cookie. Every URL under `/api/stores/{storeId}` passes one filter that
  compares the two and answers 404 (as for a store that does not exist), and the handlers never
  read the address's store at all. A test walks every endpoint under that prefix, so one added
  later is checked without anyone remembering to.
- **Three walls, each tested on its own.** The filter; the read run under RLS for the cookie's
  store (`StoreScope`); and RLS itself, which is why the query has no `WHERE store_id`. Mutations
  take each away: without the filter a foreign address gets 200, without the scope a store sees
  nothing, without the policy it sees every store.
- **What the cookie's flags do.** `HttpOnly`: no script in the page can read it, so an XSS bug
  cannot steal the session. `SameSite=Strict`: another site cannot make the browser send it, which
  is what stops cross-site request forgery. `Secure`: only over TLS. The `__Host-` prefix: the
  browser keeps it only if it is `Secure`, for path `/`, with no `Domain`, so no subdomain or
  plain-HTTP page can plant one. The local demo on plain HTTP has a named switch for the last two.
- **Cookies are encrypted with keys that must live somewhere.** ASP.NET Core Data Protection keeps
  them in a folder. Set to "in memory", it still saved a key at startup in `~/.aspnet` (found by the
  first test run), so the folder is now a required setting. A restarted server reads the same keys
  and accepts yesterday's cookie; a test checks it.
- **A stateless cookie cannot be revoked.** Signing out tells the browser to delete it; a copy
  someone kept stays valid until it expires (8 hours, not extended by use: a test moves a fake
  clock past it). A server-side session store would fix that.
- **Same origin means no CORS at all.** CORS headers are how a server *allows* another site to read
  it. Sending none, the browser lets no other site read a response. A test sends a foreign `Origin`
  and checks that no `Access-Control-*` header comes back.
- **Compare secrets in constant time.** `==` on strings stops at the first wrong character, so the
  time it takes leaks how much was right. Both sides are hashed to the same length and compared with
  `CryptographicOperations.FixedTimeEquals`; an unknown store is compared with a random stand-in, so
  the answer takes the same path either way.
- **JSON from the database is written as it came.** System.Text.Json escapes `<` in strings it
  writes itself, but a `JsonElement` read from PostgreSQL goes out byte for byte. The defence is the
  content type (`application/json`), `nosniff`, and the page showing text as text, not escaping.

| C# / ASP.NET Core | What it is | Python equivalent |
| --- | --- | --- |
| `app.MapGroup("/api/stores/{storeId}").AddEndpointFilter(...)` | routes sharing a prefix and a check | FastAPI `APIRouter(dependencies=[...])` |
| `AddCookie()` + `SignInAsync(principal)` | an encrypted session cookie holding claims | Flask-Login with `itsdangerous` |
| `AddRateLimiter` + `RequireRateLimiting("api")` | a fixed window per client address | slowapi's `@limiter.limit("120/minute")` |
| `CryptographicOperations.FixedTimeEquals` | compare secrets in constant time | `hmac.compare_digest` |
| `UseTestServer()` + `GetTestClient()` | the real app in memory, no port | FastAPI's `TestClient(app)` |

### Live updates: a notice from PostgreSQL, a ring over SignalR, a read through the API (item 6a2, ADR 016)

- **LISTEN/NOTIFY is a doorbell built into PostgreSQL.** One session runs `LISTEN storebridge_changes`;
  any session runs `SELECT pg_notify('storebridge_changes', 'alerts STORE-001')`. The notice is
  delivered only when the sender's transaction commits, and never if it rolls back, so sending it
  in the same transaction as the alert means the dashboard never hears of an alert that is not
  there. Notices stay inside one database, which is why each test database hears only its own.
- **The bell carries no data.** It names a panel and a store; the page then reads through the same
  API, store check and RLS as before. A forged notice (any login may send one) only makes a page
  re-read its own rows.
- **A listener must never sit in a transaction.** PostgreSQL keeps every notice until every
  listener has passed it; a listener holding a transaction open holds the queue, and when its
  8 GB fill, every commit that sends a notice fails, the consumer's included. The listener has its
  own unpooled connection that only waits, and a test reads its state in `pg_stat_activity`.
- **A dropped connection loses notices, so the listener rings everyone after it reconnects.** It
  listens first, then rings: whatever committed before is in the re-read, whatever commits after
  sends a notice. A test kills its backend with `pg_terminate_backend` and checks the page is rung
  with no notice sent.
- **Debounce: once at once, then at most once a second.** The first notice rings immediately; the
  rest collect in a set until the next second. A test with a fake clock sends 50 and counts 2 rings.
- **SignalR groups.** A hub keeps named groups of connections; the server sends to a group. Each
  connection joins `store:<its cookie's store>` when it connects, and the hub has no method a page
  can call, so nothing a page sends can move it to another group.
- **Cross-site WebSocket hijacking.** Browsers apply the same-origin rule to `fetch`, not to
  WebSockets: a page on another site may open a WebSocket to the dashboard, and the browser sends
  its cookies (SameSite=Strict holds them back in current browsers; the server does not rely on
  it). Browsers always send `Origin` on a WebSocket, so the server refuses any that is not its own.
- **The live connection ends with the session.** `CloseOnAuthenticationExpiration` closes a
  connection when its cookie expires; SignalR checks the real clock for this, not the cookie's
  `TimeProvider`, which its test had to allow for.

| C# / ASP.NET Core | What it is | Python equivalent |
| --- | --- | --- |
| `connection.Notification += ...; await connection.WaitAsync(timeout, ct)` | wait for a notice, or a timeout | psycopg `for n in conn.notifies(timeout=30)` |
| `class StoreHub : Hub` + `Groups.AddToGroupAsync` | a WebSocket endpoint with named groups | `python-socketio` rooms: `sio.enter_room(sid, room)` |
| `IHubContext<StoreHub>.Clients.Group(g).SendAsync("changed", "alerts")` | send to a group from outside the hub | `sio.emit("changed", "alerts", room=g)` |
| `BackgroundService` | a task that runs as long as the app does | an asyncio task started on app startup |
| `Channel.CreateBounded<bool>(1)` with `DropWrite` | a doorbell: one ring waits, more are dropped | `asyncio.Event` |
| `partial class` | one class written in two files | none: a mixin class is the nearest |

### Replaying a day over time (ADR 017)

- **Compressing time compresses the gaps between writes, not the reader's delays.** At 120x, the
  missing-export rule's 15 minutes of grace last 7.5 real seconds, while the agent still waits its
  settle time before reading a file. A replay that keeps only the timestamps right can still deliver
  data in an order a real store never would.
- **So the replay keeps the order, not just the times.** Readings run one tick behind the till: the
  export for a slot is always written a full tick before any reading after that slot. A test checks
  this at every tick, also when the replay starts at noon and the morning arrives in one burst.
- **"Changes when, never what" is testable.** When the replay ends, every file's SHA-256 matches the
  simulator's. A whole file appears at once by writing it under another name and renaming it
  (`os.replace`): a rename within one folder is atomic, so the agent sees no file or the whole file.
- **Inject the clock.** `replay()` takes `now` and `sleep`; tests pass a fake clock where sleeping
  moves time forward, so a whole day replays in milliseconds and every tick can be checked.
- **An end-to-end check of the same day.** Run 5 replays the day through the real agent, Kafka and
  cloud and compares the alerts with the ones raised when the day arrived at once: equal sets, each
  alert appearing while the replay is still running.

### The page: React, plain words, and what the browser is allowed to run (item 6a3, ADR 016)

- **One origin, so the browser does the security work.** The page, the API and the hub come from one
  address. The session cookie goes with every request on its own; no script handles a token, and
  nothing is in `localStorage`. The page asks the server which store the session is for and uses
  that answer, never what was typed into the form.
- **A Content Security Policy is a list of what the page may load.** `script-src 'self'` means only
  scripts from this server run: an injected `<script>` or `onerror=` in some event text would be
  refused by the browser even if it reached the page. Vite's build has no inline script, so the
  policy needs no exception. `frame-ancestors 'none'` stops another site from framing the page.
- **React writes text as text.** `{d.title}` becomes a text node, so `<img onerror=…>` in an alert
  shows as those characters. `dangerouslySetInnerHTML` is the one way to bypass that; the linter
  refuses it, and a test renders a hostile alert and finds no element made from it.
- **Two answers in flight can arrive in the wrong order.** Each read is numbered; an answer older
  than the one shown is dropped. Without it, a slow first read could overwrite a newer list.
- **Source maps** turn the shipped, minified script back into the original code with comments.
  Useful when debugging, a gift to an attacker in production: the build has none, a script checks,
  and the server will not serve a `.map` file even if one gets into the folder.
- **Supply chain.** `npm install --before=<date>` resolves every package, indirect ones included,
  to versions published before that date (the 7-day rule for the whole tree); `ignore-scripts`
  stops any package running code at install; `npm ci` installs exactly the lock file.
- **Tests that would pass by accident.** CI's machines run in UTC, so "shows times in UTC" would pass
  even if the page used the machine's zone. The tests run in UTC+5:30 so that bug fails.

| TypeScript / React | What it is | Python equivalent |
| --- | --- | --- |
| `useState`, `useEffect` | a component's memory, and work done after it renders (subscribe, fetch) | an object's attributes, and a callback after each update |
| `useRef` | a value that survives renders without causing one | an attribute that is not part of the displayed state |
| `vi.fn()`, `vi.mock("@microsoft/signalr")` | fakes for a function and for a whole module | `unittest.mock.Mock`, `mock.patch("module")` |
| `render(<App/>)`, `screen.findByText` | the page in a simulated browser (jsdom), found as a user would | a test client plus an HTML parser |
| `fetch(url, { method: "POST" })` | an HTTP request; the browser adds the cookie | `requests.post(url)` with a session |

### The dashboard in Compose, and in a real browser (item 6a4, ADR 016)

- **A simulated browser is not a browser.** jsdom runs the page's code but enforces no Content
  Security Policy and opens no real WebSocket. Playwright drives Google Chrome itself, so "nothing
  refused under the policy" and "the rings came over the WebSocket" are things Chrome reported, not
  things assumed. The check was broken on purpose (a policy that refuses the stylesheet) to see it fail.
- **Measure the whole path, once, end to end.** From the replayer writing the reading that raised
  the alert, through the agent, Kafka, the cloud, PostgreSQL's notice and SignalR, to Chrome showing
  it: 4.4 s. Both times come from one machine's clock (Docker's log timestamp and the browser's).
- **Build the page inside the image.** A Node stage runs `npm ci` and the build from the lock file,
  so the image never carries whatever page happened to be on someone's disk. `.dockerignore` keeps
  `node_modules` (154 MB) and the local build out of the build context: `**/` matches at any depth.
- **A Compose override file** adds or changes services without copying the main file:
  `-f compose.yaml -f compose.demo.yaml` merges them, lists added, settings replaced.
- **A volume in memory, owned by the right user.** A fresh named volume belongs to root; a non-root
  container cannot write to it. The demo's live folder is a tmpfs volume created with
  `uid=65534` (nobody), at most 64 MiB. The agent's own state stays on disk: it refuses tmpfs.
- **Kestrel's request limit.** By default a request body may be 30 MB, which any client can make the
  server buffer. 16 KiB is far more than a sign-in needs; past it the answer is 413. Tests in memory
  (TestServer) skip Kestrel, so the check is against the real container.

| Tool | What it is | Python equivalent |
| --- | --- | --- |
| Playwright `page.on("websocket")`, `framereceived` | watch the browser's WebSocket and its messages | Selenium with Chrome DevTools logging |
| `page.addInitScript` + `securitypolicyviolation` | code run in the page before its own, to record what the browser refused | a browser extension, or CDP events |
| `docker compose -f a.yaml -f b.yaml` | one system from two files, the second overriding | none built in: a merged dict of two YAML files |
| `ConfigureKestrel(k => k.Limits.MaxRequestBodySize = …)` | refuse a large body with 413 | `client_max_body_size` in nginx, or Starlette middleware |

### The cooler chart (item 6b, ADR 016)

- **Bucket, and keep the extremes.** Five-minute buckets cut a day from 1,440 readings to 288 points
  a cooler. Each keeps its lowest and highest value (`min`, `max` with `FILTER`), never the average:
  a three-minute spike to 17 °C is the thing a manager must see.
- **`date_bin('5 minutes', t, origin)`** puts each time in its bucket in PostgreSQL; the store's
  clock (its latest reading) sets the window, never the server's wall clock, so a replayed day or a
  late upload draws the same.
- **A chart is a picture of a sentence.** Each chart has a sentence above it ("latest 3.2 °C; highest
  17.2 °C at 11:50 UTC; at or above 5 °C in 2 five-minute blocks; 2 defrosts"), and the SVG's
  `aria-label` repeats it for a screen reader. The tests check the sentence, which is easier to
  check than pixels.
- **Plain SVG instead of a chart library**: `<polyline>`, `<line>` and `<rect>` with CSS classes. No
  package to audit, and nothing the Content Security Policy has to allow.
- **Refs belong in effects, not in rendering.** The React linter refused readers built in `useMemo`
  (which runs while drawing) because they hold refs; they are now made in the effect that connects.
- **macOS ignores the case of file names; Linux does not.** `Coolers.tsx` and `coolers.ts` were the
  same file to macOS. Name files so they differ by more than case.
- **"Idle" is not "ready".** A database connection is idle for a moment after it opens, before it has
  run anything. A test that waited for idle passed here and failed on CI's slower machine; it now
  waits for the statement it needs (`pg_stat_activity.query = 'LISTEN …'`).

### Events waiting at the store: a heartbeat outside the queue (item 6c2, ADR 018)

- **A heartbeat says "I am alive, and here is my state".** The agent sends one every minute: how many
  events wait, how many it gave up on, when the oldest waiting one was stored.
- **Not through the outbox.** The outbox is a queue: during an outage a heartbeat would wait behind
  the backlog and arrive stale, after the backlog it describes had gone. Sent directly, a heartbeat
  either arrives now or not at all, and "not at all" is the honest signal of an outage.
- **Silence needs a clock on the reader's side.** A quiet agent sends nothing that could ring the
  page, so the page reads the health on a 30-second timer, and calls the agent overdue after three of
  its own intervals.
- **Telemetry must not look like data.** The status has no event time: the rules read the store's
  clock from event times, and a status stamped a week later hid the day's real missing export.
- **Keep checks exact rather than tolerant.** The real run's pause checks count exactly what Kafka
  wrote; a status in that socket would make the count off by one for an unrelated reason. Statuses
  are off there (`StatusEverySeconds: 0`) and on in the replayed day, whose alerts must still match.

### Sales per half hour: money by when it happened (item 6d, ADR 016)

- **Event time, not arrival time.** A sale belongs to the half hour it was rung up in. Totalled by
  when it reached the cloud, an outage would show as a dead hour and then a rush when the backlog
  landed. `date_bin('30 minutes', occurred_at, …)` in PostgreSQL puts each sale in its half hour
  (Python: `t.replace(minute=t.minute // 30 * 30, second=0)`).
- **An empty bar is not a zero.** The bars match the till's export cadence, so a missing export is
  exactly one half hour with nothing in it. The page names it ("No sales arrived for 18:30–19:00
  UTC") instead of drawing £0, which would read as a quiet half hour.
- **Money stays exact end to end**: `numeric` in PostgreSQL, `decimal` in C#, `Decimal` in the
  check's Python. The browser's numbers are floating point, but it only adds a day's half hours and
  shows two decimals, so the rounding never reaches a penny.
- **Check against the source, not against yourself.** The container check works out each half hour
  from the till files in Python, with the agent's documented rules (what it sets aside, what counts
  as the same sale), and the dashboard's answer must match to the penny. Re-running the server's own
  query would only prove the query agrees with itself.
- **A test must be able to tell two answers apart.** The first busiest-half-hour test had the most
  sales and the most receipts in the same half hour, so picking by receipts would have passed.
- **A gap means something only against a schedule.** "No sales from 22:00 to 07:00" is a closed
  store, not a fault. The panel shows the store's trading day and names empty half hours only
  between its opening and closing, so a missing first export is caught and the night never is.
- **"Today" is the store's, not the server's.** The day and its half hours come from the store's
  time zone. In Kathmandu (5 h 45 min ahead of UTC) a half hour starts at :15 or :45 UTC, and a sale
  at 18:20 UTC is already the next day there. On the day the clocks go forward, 01:00 never happens
  in London; an opening set to it becomes 02:00, the first time the clock showed.
  Python: `datetime.combine(day, time, tzinfo=ZoneInfo("Europe/London"))`.
- **Two settings that must agree should be checked, not trusted.** The agent reads the till's times
  in its `StoreTimeZone`; the dashboard draws the sales day in its own. The agent now says its zone in
  each status, and the panel warns when they differ. Two names for the same clock (`GB` and
  `Europe/London`) count as the same: the check compares the zones' rules, not their names.
- **A name from outside is data, even when it is "just" a time zone.** The zone's name comes from
  the store, and the lookup reads a file named after it; a test sends `../../../etc/passwd`, and the
  answer must be "not the same", never a file read.

### An advisory that arrived mid-session (`cross-spawn`)

- **Check an advisory before you upgrade for it.** A critical advisory for `cross-spawn` (a tool
  eslint uses) arrived mid-session, with six releases in nine hours (7.1.0–7.1.2 and
  6.0.7–6.0.9). Before installing: the advisory is GitHub-reviewed with a CVE, published in the project's own repository by its
  long-time maintainer, the same npm publisher as before; it affects Windows only. The release notes
  showed 7.1.0 fixed it, 7.1.1 fixed a second injection found the same day, and 7.1.2 a regression,
  so 7.1.2, not the first fixed version. A burst of new releases is also what a hijacked package
  looks like, which is why the 7-day rule exists and why the exception needs that evidence.

### The till's own faults, through the real run (Must tier)

- **A file the till leaves cut off mid-row.** The agent waits for a file to stop changing, and a file
  without a final newline waits longer still (10 s in the real run, 5 minutes by default). Then it
  stores the complete rows and sets the cut row aside, and when the till finishes the row, it reads
  the file again: only the new rows are stored, and the cut row is marked resolved. The real run
  stalls a till mid-row and finishes it later; every row arrives once.
- **A column renamed by a till update.** The agent refuses the file whole instead of guessing which
  column holds the price, and says which column is missing. The cloud raises "file not read" with
  that reason. Once the store's IT maps the new name in configuration and restarts the agent, the
  agent tries the refused file again by itself (it retries every file it did not read after a
  restart, because configuration only changes across one), so nothing needs resending.
- **The test was wrong, not the agent.** The first version of the check had the till resend the
  file; the agent had already read the refused one after its restart, so the resent copy was
  rightly a duplicate. The real run showed the better behaviour, and the check now expects it.
- **The last batch before a stop.** With the till's faults in the day, their alerts were missing
  from the real run, yet the rules found them when given the very same events. The run stops the
  cloud as soon as it has stored everything, and the cloud stores a batch, marks it done, then runs
  the rules: the stop cut the rules short. Nothing was lost (the rules run everywhere at startup),
  but the alerts waited for the next start while their events already showed. A stop now gives the
  rules up to 5 s to finish. It hid until now because the day's last batch never held an alert.
- **Replay the evidence before you guess.** Feeding the agent's own stored events into a test
  database showed in a minute that the rules were right and the timing was wrong.
- **A guard no test can tell apart is not paying for itself.** A check on the time zone's name before
  looking it up survived its planted bug: .NET's lookup already refuses a name that is a path. The
  check went; the test that sends `../../../etc/passwd` stayed, so CI on Linux proves it too.

### Azure Event Hubs: Kafka without a Kafka broker (ADR 019)

- **The pieces.** A *namespace* is the server Azure runs for you, billed by the hour whether used or
  not. Inside it, an *event hub* is a Kafka topic, split into *partitions*. A *shared access policy*
  is a named key with rights (Send, Listen, Manage). A *resource group* is a folder for everything:
  delete it, and everything inside goes with it.
- **Same code, other settings.** Event Hubs has a Kafka endpoint (Standard tier and up, port 9093).
  A Kafka client reaches it over TLS (`SASL_SSL`) with the username `$ConnectionString`, literally,
  and a policy's connection string as the password. In Python's `confluent_kafka` it is the same
  four settings: `security.protocol`, `sasl.mechanism`, `sasl.username`, `sasl.password`.
- **A template, not clicks.** Bicep describes the end state; `az deployment sub what-if` shows what
  would change before `create` does it. Running it again changes nothing that already matches, so a
  half-failed run is fixed by running it again. A deployment's outputs stay in its history, so keys
  are never outputs: `az` writes them straight into a git-ignored file.
- **A budget only emails.** It never stops spending, and its cost data lags by hours. Deleting the
  resource group is what stops the bill.
- **"Speaks Kafka" is not "is Kafka".** Kafka 4.4's own console consumer reads nothing from Event
  Hubs, which closes the connection it fetches on; .NET's client (librdkafka) works. Event Hubs keeps
  a consumer group's committed offsets but does not list the group, so Kafka's tools say it does not
  exist. Both were found by running the real thing, not by reading about it.
- **When you cannot look at the state, test the behaviour.** The offsets cannot be read, so the real
  run restarts the cloud with the same group: given nothing to read, its offsets were kept. A group
  never used was given all 12,217 messages in under 20 s, so 20 s of silence means something.
- **A check must be able to fail.** The first version of that check watched the cloud's row count,
  but a message read again writes nothing: the count could never rise. It now watches for the line
  the cloud logs for every batch it is given, which a group never used logged within seconds.

### Tracing: one trace per file, from the store to the alert (ADR 020)

- **The words.** A *trace* is one piece of work across processes; a *span* is one step of it, with a
  name, a start, a duration and a parent. *OpenTelemetry* is the open standard for making them; a
  backend (here Application Insights) stores and draws them. The W3C `traceparent` value carries a
  trace between processes: `00-<32 hex trace ID>-<16 hex span ID>-<flags>`.
- **In .NET a span is an `Activity`.** `ActivitySource.StartActivity("read file")` starts one, and
  returns null when nothing listens, so the code says `span?.SetTag(...)`. Python's equivalent is
  `with tracer.start_as_current_span("read file") as span:`. `Activity.Current` is the span in
  effect, carried along `await`s like Python's `contextvars`.
- **Put the trace in the data.** The outbox row keeps the read's span; the Kafka message carries the
  send's span in a header; the cloud's rows keep the span that stored them. So a batch sent after a
  restart, or read again after a crash, still lands in its file's trace. A trace kept only in memory
  would end at the first restart.
- **A header from outside is input like any other.** The cloud accepts only a well-formed
  `traceparent`, writes back what it parsed rather than what it received, and the database refuses
  anything else.
- **Defaults to check.** The Azure exporter keeps 5 traces a second by default and drops the rest;
  it also sends metrics and Microsoft's usage statistics unless told not to. Every one of those was
  read from the package's own documentation and switched off or up on purpose.
- **What .NET writes is not what you assumed.** The agent stores flags `03`, not `01`: .NET sets the
  W3C level-2 "random trace ID" bit as well as "sampled". The cloud already accepted it; the real
  run's first check did not, and failed on all 12,261 events until its pattern took any flags.
- **What only the real run can show.** Unit tests use a fake Kafka, so the real header is written and
  read only in the real run. Two planted bugs there (a header sent as `trace-parent`, looked up as
  `traceParent`: Kafka's header names are case-sensitive) were each caught by it.
- **Where the spans are in Azure.** Rows in Log Analytics tables: the agent's spans and the alerts'
  in `AppDependencies`, the cloud's store spans (a consumer's) in `AppRequests`. `OperationId` is the
  trace ID, `Id` the span, `ParentId` its parent's span (a root's is its own trace ID). Query them in
  KQL (Kusto Query Language), e.g. `union AppDependencies, AppRequests | where OperationId == '<trace
  ID>'`, from the portal's Logs page or with `az rest` against `api.loganalytics.io`. Spans arrive
  minutes after they are made, so a check waits for them.

### New alerts that pop up (ADR 016, decision 11)

- **A live region.** A screen reader reads a page when asked; it announces a change only inside an
  element marked `aria-live`. `polite` waits until the reader is quiet; `assertive` interrupts. The
  region must be in the page before anything is added to it, or the first pop-up is not announced.
- **The tab's title is the page's only voice in a background tab.** `document.title` is set from
  React in an effect, after the render, and set back when the dashboard closes (sign-out). Python
  has no equivalent; it is browser state, like a global that the page owns.
- **One state, two views.** The pop-ups and the "New" marks both come from one set of unseen alert
  keys; dismissing a pop-up removes its key, so the two can never disagree.
- **A test that finds a title twice.** Testing Library's `findByText` fails when two elements match;
  once the pop-up repeats an alert's title, a test waits for the list's heading by role instead.
