# Learning notes

Plain language first, then the technical term, with a Python equivalent where it helps.
One short section per concept, added as we touch it. Newest concepts go at the bottom of
each part.

---

## Part 1 — C#, .NET and this repository

### How C# and .NET fit together

**C#** is the language you write. **.NET** is everything underneath it: the engine that runs
the compiled program (the *runtime*), the standard library, and the `dotnet` command-line
toolkit. Loosely, C# is to .NET what Python-the-language is to CPython-plus-the-standard-library.

### Is a `.cs` file the same idea as a `.py` file?

As "the file you type code into", yes. One structural difference shapes everything else:

| | Python | C# |
| --- | --- | --- |
| You write | `app.py` | `App.cs` |
| To run it | `python app.py` — straight from source | `dotnet build` **must** compile it first |
| What that produces | `__pycache__/*.pyc`, a silent side effect | `EdgeAgent.dll` — a real artifact you ship |
| When mistakes surface | mostly when that line executes | at **build** time, before anything runs |
| Typing | optional hints, not enforced at runtime | enforced by the compiler; it refuses to build |

The third row is why containers suit this project: we ship the compiled `.dll`, not the source.
The fourth row is why this repo sets warnings-as-errors — in Python a typo in a rarely-taken
branch ships to production; here the build refuses.

Three more mappings worth knowing:

- **Namespace** ≈ a Python package/module path. Unlike Java, the file name does not have to
  match the class name.
- **Assembly** (`.dll`) ≈ a built, installable wheel. One project compiles to one assembly.
- **NuGet** ≈ PyPI. `dotnet restore` ≈ `pip install -r requirements.txt`. Packages land in a
  shared cache (`~/.nuget/packages`), not per-project, so there is no `venv` equivalent —
  isolation comes from each project declaring its own versions.

### What `src/` and `tests/` actually are

Nothing magic: plain folders, a near-universal convention.

- **`src/`** ("source") holds code that ships to a customer. Everything under it is part of the
  product.
- **`tests/`** holds code that only ever runs on our machine or in CI. It is never shipped.

The split is a safety boundary, not decoration. Three things follow from it: the test project can
reference the agent but never the reverse; `tests/` sets `IsPackable=false` so it can never be
published; and the Dockerfile copies **only** `src/EdgeAgent/`, so test code physically cannot
reach a store. Python's equivalent is the `src/` layout with `pyproject.toml` and a sibling
`tests/`.

### The build files, and why each exists

| File | What it is | Python-ish equivalent |
| --- | --- | --- |
| `StoreBridge.slnx` | The **solution**: the list of which projects belong to this repo, so one `dotnet test` at the root builds and runs everything. `.slnx` is .NET 10's XML format; older projects use `.sln`. | a uv/Poetry workspace manifest |
| `Directory.Build.props` | Settings MSBuild applies automatically to **every** project in this folder and below. One place to change them. | a shared `[tool.*]` section in `pyproject.toml` |
| `src/EdgeAgent/EdgeAgent.csproj` | One project's identity and its package list. | `pyproject.toml` for one package |
| `global.json` | Repo-level settings for the `dotnet` tool itself. Ours selects the test runner. | `.python-version` / a tool-config file |
| `obj/`, `bin/` | Generated: intermediate build state and final output. Never committed; `.gitignore` excludes them. | `__pycache__/`, `build/`, `dist/` |

What `Directory.Build.props` sets, and why:

| Setting | Plain meaning | Why we want it |
| --- | --- | --- |
| `TargetFramework net10.0` | which .NET to build for | one place, not per project |
| `Nullable enable` | the compiler tracks which values could be absent and warns when you ignore it | removes the most common crash class in C# |
| `ImplicitUsings enable` | common imports are automatic | less boilerplate per file |
| `TreatWarningsAsErrors true` | any compiler complaint fails the build | our promise is "never lose an event"; "I'll fix that warning later" is how silent bugs ship |
| `InvariantGlobalization true` | do not load the operating system's language/culture data | the container needs no ICU library, and dates and decimals parse identically on a laptop, in CI and in a store. Trade-off: locale-specific *display* formatting must then be explicit, which is the correct way anyway |

### `Program.cs` and the host

`Program.cs` is the entry point — the first code that runs. ≈ Python's
`if __name__ == "__main__":` block. Ours is about ten meaningful lines, and all of them *wire
things together* rather than do work:

1. Build a **host** — a manager object that owns logging, configuration, startup and shutdown,
   and the catalogue of available services. The host is why this file stays short.
2. Read the `EdgeAgent` section of configuration into a settings object **and validate it before
   startup**, so a bad value stops the program at boot with a clear message instead of leaving a
   silently dead agent sitting in a store.
3. Register the real system clock.
4. Register the worker loop as a background service.
5. Run.

### Dependency injection

Step 3 above looks pointless and is the most important line in the file. The worker does not
reach out and grab a clock; the clock is **handed to** it. Anything a component needs is passed
in, not fetched. The technical name is **dependency injection**; Python's equivalent is passing
`clock=` into a function instead of calling `datetime.now()` inside it.

The payoff is immediate: tests hand the worker a *fake* clock, so a behaviour that takes 90
seconds in production verifies in about 25 milliseconds.

### Options and configuration binding

`EdgeAgentOptions` is a small class holding settings (`HeartbeatSeconds`) with a rule attached
(`[Range(1, 3600)]`). Configuration is read into it and the rule is checked at startup.
≈ a `pydantic-settings` class.

Sources are layered, later overriding earlier:

1. `appsettings.json` — defaults, committed, **never secrets**
2. `appsettings.Development.json` — local-development overrides
3. **environment variables** — override both

That third layer is how `-e EdgeAgent__HeartbeatSeconds=2` changed the interval inside a running
container with no rebuild. The double underscore is how an environment variable expresses nesting:
`EdgeAgent__HeartbeatSeconds` means section `EdgeAgent`, key `HeartbeatSeconds`.

### Worker Service and `BackgroundService`

A **Worker Service** is a .NET program with no user interface that just runs. `BackgroundService`
is the base class for one long-running job inside it: you implement `ExecuteAsync`, and the host
starts it at boot and asks it to stop at shutdown. ≈ a `while True:` daemon supervised by systemd,
except the host hands you a **cancellation token** — a flag meaning "please stop now" — so
shutdown is cooperative rather than a kill.

### Why a heartbeat?

A heartbeat is a message that says only "I am alive", sent on a fixed interval. It exists because
of a specific failure mode: **silence is ambiguous.**

If the cloud has received nothing from store 42 for three hours, that could mean the store was
quiet, or it could mean the agent crashed, the broadband died, or the back-office PC was switched
off. Those look identical from the cloud, and they need opposite responses. A heartbeat removes
the ambiguity: *expected* traffic that stops is a detectable event, whereas absent traffic is not.
The dashboard's "last seen 4 minutes ago" per store comes directly from this.

Real-life version: a shop's alarm panel phones the monitoring company on a schedule even when
nothing is wrong. A missed check-in is itself the alert — which is also why cutting the phone line
does not defeat it.

Three reasons it is the *right* first thing to build:

1. It proves the whole chain end to end (process starts, config is read, logging works, shutdown
   is clean) with no connectors or database to go wrong.
2. It is the same loop later items extend. The heartbeat path becomes the connector-health and
   "last seen" feature in the pre-freeze list, so it is not throwaway scaffolding.
3. It gave us something real to test, which is how we found an actual ordering bug (below).

### How this skeleton supports the next items

The worker is deliberately a *shape*, not a toy. Later items slot into named places in it:

| Later item | Where it goes | What already works for it |
| --- | --- | --- |
| **3. File-drop connector** | a new service registered in `Program.cs`, called from the worker loop | the loop, the injected clock, logging, the configuration pattern for the watched folder |
| **3. Mapping + quarantine** | services the connector calls | the options/validation pattern, so a bad mapping config fails at startup rather than mid-shift |
| **4. SQLite outbox** | a service the connector writes to, drained by the loop | graceful shutdown — the outbox is only safe if the process stops *between* units of work instead of being killed mid-write, which is exactly the exit-code-0 behaviour we verified |
| **4. "kill mid-send" chaos test** | run against the container | a container that stops cleanly, and an entry point that is PID 1 so signals reach it |

The one thing worth noticing: item 4's whole guarantee ("nothing lost or duplicated") depends on
the shutdown behaviour proven in item 1. That is why the exit code was the "done when" test and
not a detail.

### Testable time: `TimeProvider`

`TimeProvider` is .NET's injectable clock. `PeriodicTimer(interval, timeProvider)` takes it, so in
tests a `FakeTimeProvider` lets us say "pretend 30 seconds passed" and the loop ticks immediately.
≈ `freezegun`, or passing a `clock` callable.

**The bug this found.** The first version logged "EdgeAgent started" *before* creating the timer.
Advancing a fake clock while no timer is registered is a **silent no-op**, so the test advanced
time into the void and saw zero heartbeats. The fix went into the *production* code, not the test:
arm the timer first, then log — which also makes that log line truthfully mean "now ticking"
rather than "about to try". The test uses that line as its starting barrier.

The lesson generalises: when a test fails, first ask whether the test is wrong or the code is. Here
it would have been easy (and wrong) to paper over it with a sleep in the test.

### xUnit v2 vs v3, and the Microsoft Testing Platform

**xUnit** is the test framework; ≈ `pytest`. The naming is genuinely confusing: the third
generation ships as a package called `xunit.v3` whose version number is `4.x`, while the older
line is a package called `xunit` at `2.x`. The .NET 10 SDK template still generates the v2 setup.

v3 test projects are **standalone executables** — the built test assembly runs the tests itself
instead of being loaded by a separate runner process. That is the Microsoft Testing Platform (MTP)
model. On .NET SDK 10, `global.json` selects it:

```json
{ "test": { "runner": "Microsoft.Testing.Platform" } }
```

Migrating cost us three package references and no test-code changes at all: `[Fact]`, `Assert` and
`FakeTimeProvider` are source-compatible between the two.

---

## Part 2 — Containers

### Docker daemon, image, container

Three words that get used interchangeably and should not be:

- The **daemon** (or *engine*) is a background program on your machine that actually builds and
  runs containers. "Docker Desktop is running" means the daemon is up. The `docker` command you
  type is only a **client** that sends requests to it — which is why every command fails with
  "cannot connect to the Docker daemon" when Docker Desktop is closed. ≈ `postgres` the server
  process versus `psql` the client.
- An **image** is a read-only, layered snapshot of a filesystem plus the command to run. ≈ a built
  wheel, or a VM template. Images do not run.
- A **container** is one running instance of an image, with its own isolated processes, filesystem
  and network. ≈ the running process you get from the wheel. Many containers can come from one
  image, and each starts from the image's pristine state.

Why bother at all: the image carries its own operating-system libraries and .NET runtime, so "it
worked on my laptop" and "it works on the shop's back-office PC" become the same statement. For a
field-deployed agent that is the entire point.

### Why Linux and Ubuntu, when the simulator is Python and the laptop is a Mac?

Four separate things, easy to conflate:

1. **Your laptop** is macOS on Apple Silicon. Unchanged. Nothing is installed on it beyond .NET
   and Docker Desktop.
2. **The container** has its own tiny Linux filesystem inside it — here Ubuntu 24.04 LTS, verified
   by reading `/etc/os-release` from inside the built image rather than assuming. This is normal:
   essentially all server containers are Linux, because that is what servers and cloud platforms
   run. Docker Desktop runs a small Linux virtual machine to host them, which is why `docker
   version` reports the server as `linux/arm64` while the laptop is macOS.
3. **The .NET program** is cross-platform. The same `.cs` files compile and run on macOS for
   development and on Linux inside the container. We never install Ubuntu on the Mac.
4. **The Python simulator** is a *separate program* standing in for the customer's own systems. It
   runs on the laptop (or later in its own container) and produces the CSV files and sensor
   messages the agent consumes. The two never share a language or a process — that separation is
   deliberate, because a real customer's systems are not written in our stack either.

So: no, nothing about Linux needs installing. Choosing *which* Linux goes in the image is a real
decision, recorded in ADR 001.

### Multi-stage builds

One `Dockerfile`, two `FROM` lines. The first stage uses the big **SDK** image (compilers, NuGet,
our source) to produce a published folder. The second stage starts fresh from the small **runtime**
image and copies *only* that folder. Everything else from the first stage is discarded.

≈ building a wheel in one image and `pip install`-ing it into a slim one.

Measured here: the SDK base image is 337 MB compressed, the runtime base 83 MB — about 254 MB less
to download per store, plus no compiler and no source code sitting on a shop PC.

The ordering trick is just as important. We copy the `.csproj` and run `dotnet restore` *before*
copying any source code. Docker caches each instruction, so editing a `.cs` file no longer
invalidates the restore layer and rebuilds take seconds. ≈ `COPY requirements.txt` before `COPY .`.

### Non-root containers

Microsoft's base images ship a non-root user called `app` and expose its numeric id as `$APP_UID`;
`USER $APP_UID` switches to it. Verified by running `id` inside the image: `uid=1654(app)`.

Two benefits. If the container is ever compromised, the process is not root and cannot write
outside what we gave it. And it surfaces "this only worked because it was root" bugs now, on a
laptop, instead of at a customer site.

### `.dockerignore`

Like `.gitignore`, but for what Docker is allowed to *see* when building. Two jobs: keep the build
context small, and make it impossible for `private/`, `.env` or a local database to be baked into
an image layer by accident. The `COPY` lines in the Dockerfile choose what enters the image;
`.dockerignore` is the safety net underneath them. Both matter — defence in depth.

### SIGTERM and graceful shutdown

**Signals** are short messages the operating system sends a process. `docker stop` sends
**SIGTERM** ("please finish and exit"), waits ten seconds, then sends **SIGKILL** ("stop now",
which cannot be caught or handled).

.NET's host listens for SIGTERM and cancels the worker's cancellation token, so the loop exits,
logs a summary and returns. ≈ `signal.signal(signal.SIGTERM, handler)`.

Two details make it work, and both are easy to get wrong:

- `ENTRYPOINT ["dotnet", "EdgeAgent.dll"]` in **exec form** (a JSON array) makes the app PID 1, so
  the signal reaches it. A shell form (`ENTRYPOINT dotnet EdgeAgent.dll`) wraps it in `/bin/sh`,
  which does not forward signals — the app never hears SIGTERM and gets SIGKILLed ten seconds later.
- The worker catches `OperationCanceledException` instead of letting it escape, so cancellation is
  a normal ending rather than a crash.

**How to read the exit code**, because this is the actual test:

| Exit code | Means |
| --- | --- |
| `0` | clean, intentional shutdown — what we want |
| `143` | `128 + 15`, killed by SIGTERM — the process did not handle it |
| `137` | `128 + 9`, killed by SIGKILL — it ignored SIGTERM for the full ten seconds |

We measured `0`, in well under a second. We also saw `143` by accident when a mistyped command
stopped the container 91 ms after launch, before the host had installed its handler — a useful
illustration of what the failing version looks like.

Why this matters beyond tidiness: at item 4 the agent will hold unsent events in a SQLite outbox.
"Nothing lost or duplicated" is only achievable if the process stops *between* units of work.
A process that gets SIGKILLed mid-write is how you corrupt an outbox.

---

## Part 3 — Git

### The stages: working tree, staging, commit, push, pull request

Five distinct things, often blurred together.

| Stage | What it is | Command |
| --- | --- | --- |
| **Working tree** | your files as they are on disk right now | just editing |
| **Staging area** (the *index*) | a tray holding exactly the changes that will go into the next snapshot | `git add <path>` |
| **Commit** | a permanent, timestamped snapshot of the tray, with a message saying *why*. Lives only on your machine | `git commit -m "..."` |
| **Push** | uploading commits to a server, so they exist somewhere other than your laptop | `git push` |
| **Pull request** | not a Git concept at all — a *hosting-platform* feature. "Here is a branch of commits; please review and merge." A discussion page wrapped around a diff | `gh pr create` |

### Why the staging area is important

It feels redundant until it saves you, and then it is indispensable. It exists because **what you
changed and what you want to record are different things.**

A realistic moment from this project: while fixing the timer-ordering bug there were four kinds of
change in the working tree at once — the real fix in `Worker.cs`, the test that proves it, a
throwaway `Probe.cs` written only to isolate the problem, and a diagnostic `Console.WriteLine`.
Without staging the only options are "commit all four" or "commit nothing". With it, you stage the
fix and the test, commit that as one clean, explainable change, and then delete the scrap. The
history ends up telling the truth about the bug instead of burying it.

Four concrete things it buys:

1. **Commits that mean one thing**, so the history explains itself later — and reads well to anyone
   reviewing the project.
2. **A deliberate review step.** `git status` before `git commit` is the last checkpoint where a
   `.env`, a credential or a private note can be caught. Once committed, it is in the history
   permanently, even if a later commit deletes it.
3. **Partial commits of one file** (`git add -p`), when a file holds two unrelated edits.
4. **A stable snapshot to compare against**: `git diff` shows unstaged work, `git diff --staged`
   shows what is about to be committed.

Python's closest analogue is nothing — this is genuinely a Git idea.

### Author identity, and the `noreply` option

Every commit records two identities, the **author** (who wrote it) and the **committer** (who
applied it); normally both are you. Git reads them from `user.name` and `user.email`, and when
those are unset it invents one from your operating-system account and hostname — which produces a
plausible-looking address that is not real.

Two consequences. A hosting platform links a commit to your profile by matching the commit's email
to a verified address on your account, so a wrong email means the commit shows as an unknown author
and does not count toward your contribution graph. And **commit emails in a public repository are
permanently public**, and are routinely scraped.

Hosting platforms therefore offer a private `noreply` address of the form
`<id>+<username>@users.noreply.github.com`. Commits made with it still link to your profile and
still count, while your real address never appears. Set per repository with `git config user.email`,
or for every repository with `git config --global user.email`.

### Does a busy history look bad?

Commit *count* and *frequency* are irrelevant; **legibility** is everything. What actually reads
badly: messages like `fix`, `fix2`, `update`; one enormous commit holding a week of unrelated work;
committed secrets or build output; and a repo whose tests do not pass. Experimental commits are
fine — "I tried the fake-clock approach, it exposed an ordering bug, here is the fix" is a *better*
story than a suspiciously clean history.

---

## Part 4 — Data

### Why we did not merge the datasets

A natural instinct when handed several datasets is to clean them, deduplicate and merge them into
one bigger, richer table. That is the right move for a **modelling** problem — more training rows
usually help. It is the wrong move here, for a reason worth internalising.

**A join requires a key.** To combine two tables you need a column identifying the same thing in
both: the same customer, the same product, the same store, the same instant. Our candidates share
none. One is a UK online gift wholesaler's invoice lines; another was US grocery *delivery* orders
with hour-only timestamps and no prices; a third is a US household panel whose dates are day
*numbers* rather than calendar dates. A merged row would be simultaneously a UK wholesale invoice
and a US delivery — a record corresponding to nothing that ever happened. And deduplication needs
an identity to deduplicate *against*; with no shared key there is nothing to compare.

**We also do not need rows.** We need a **generator**: something that produces a store-day on
demand, with faults injected at known times so we can score our alerts. A generator is configured
by *distributions* — "what share of the day's shoppers arrive at 14:00", "how much does an item
cost" — not by examples. So the right operation is "fit each parameter from the one source that is
actually valid for it", which is what `sim/profiles/` does.

### Why the incidents are synthetic even though the data is real

To measure an alerting system you need to compare what it fired against **what was actually
wrong** — precision (of the alerts raised, how many were real) and recall (of the real problems,
how many were caught). That needs a list of the real problems: an answer key.

No public dataset has one. So the faults are injected by the simulator, which means they are
labelled by construction — we know exactly when the cooler went warm because we decided. Deriving
"incidents" from anomalies in real data instead would mean grading our rules against labels we had
*guessed*, which is the simulator marking its own homework wearing a disguise.

Analogy: a flight simulator. The aerodynamics come from measurements of real aircraft; the engine
fire happens when the instructor presses a button. You cannot certify a pilot by waiting for a real
emergency, and you cannot measure recall against incidents you are not certain occurred.

### Provenance, and what belongs in git

Raw downloads never enter the repository. `data/raw/` is git-ignored and currently holds about
200 MB. What *is* committed is `sim/profiles/*.profile.json` — a few kilobytes each — holding the
fitted parameters plus a **provenance block**: source name, URL, licence, the attribution string,
how many rows were used, the date range, and the known limitations.

Three reasons that split is right. Licensing: we are permitted to publish derived aggregates with
credit, and publishing bulk copies of someone's dataset is a different question. Reviewability: a
2.5 KB JSON file can be read in a diff, a 44 MB spreadsheet cannot. Honesty: the provenance block
is what lets any number in this project be traced back to its source or identified as an
assumption.

### Proxies, and saying so

The arrival curve is fitted from **street footfall near shops**, not from shop entries. That is a
proxy, and the honest thing is to name it rather than let the chart imply otherwise. The profile
records the limitation in the file itself.

A proxy also forces a judgement call, and judgement calls should be checked rather than asserted.
Here it was *which sensors*: Bourke Street Mall is a pedestrian-only shopping street, while
Flinders Street Station's barriers count commuters. Those two produce opposite shapes — a broad
midday shopping plateau versus a sharp 08:00/17:00 double-spike with a midday dip. Averaging all 97
sensors would have blended them invisibly. So the profile keeps the station curve alongside the one
we use, explicitly marked as not fitted, making the effect of the choice visible to anyone reading
it.
