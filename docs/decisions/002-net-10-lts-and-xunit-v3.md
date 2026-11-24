# 002 — Target .NET 10 LTS, and test with xUnit v3 on the Microsoft Testing Platform

- **Date:** 2026-11-22
- **Status:** accepted

## Context

Two version choices had to be made before writing much code, because both are expensive to change
later and both get asked about.

**Which .NET?** .NET 11 was released on 2026-11-10, eleven days before this decision. .NET 10 LTS
shipped a year earlier (2026-11-11 for its latest patch, 10.0.15).

**Which test framework?** The .NET 10 SDK's `dotnet new xunit` template still generates xUnit v2
(`xunit` 2.9.3) with the older VSTest runner, plus `Microsoft.NET.Test.Sdk`,
`xunit.runner.visualstudio` and `coverlet.collector`. xUnit's current generation is the `xunit.v3`
package at 4.0.3, built on the Microsoft Testing Platform (MTP).

## Decision

**Target `net10.0`** (LTS), pinning package references to the 10.0.x servicing band.

**Use xUnit v3** (`xunit.v3` 4.0.3) in MTP mode, selected via `global.json`:

```json
{ "test": { "runner": "Microsoft.Testing.Platform" } }
```

and drop `Microsoft.NET.Test.Sdk`, `xunit.runner.visualstudio` and `coverlet.collector`.

## Alternatives considered

- **.NET 11 (STS).** Newest, and would look current. Rejected on ecosystem maturity: it is eleven
  days old, and the libraries this project depends on next (Kafka client, Npgsql, EF Core) need
  .NET 11-tested releases. Being an early adopter on a time-boxed project risks losing a day to
  someone else's bug for no functional gain.
- **.NET 9 or 8.** Rejected outright: both reached end of life on 2026-11-10.
- **Staying on xUnit v2.** Still supported, and it is what the template produces, so zero work.
  Rejected because the migration is cheapest now, at two test files, and v2's runner is the one
  heading for deprecation. Revisiting this at forty test files would be a chore.
- **xUnit v3 but keeping the VSTest packages alongside it.** xUnit's own documentation recommends
  this for backward compatibility with older IDE runners. Rejected for this repo: tests are run by
  `dotnet test` locally and in CI, where MTP works, and carrying three extra package references to
  support a runner we do not use is exactly the redundancy this project is trying to avoid. Adding
  them back is a two-line change if an IDE turns out to need them.
- **Keeping `coverlet.collector`.** Rejected twice over. We have no coverage gate, so it measured
  something nobody read — and xUnit's MTP documentation states the standard Coverlet flow is not
  supported under MTP, so it would have quietly stopped working. It comes back the day there is a
  real coverage threshold in CI.

## Why (the short version)

An honest wrinkle: the usual "LTS lasts longer" argument does not hold right now. Because 11
shipped a year after 10, .NET 10's three-year LTS and .NET 11's two-year STS both end on
2028-11-14. So I picked 10 for different reasons — 11 was eleven days old and the Kafka and
Postgres libraries I need next hadn't been validated on it, LTS is what enterprise IT standardises
on for software installed in a building for two years, and from 10 the next move is a single hop to
.NET 12 LTS rather than a forced annual upgrade. On tests I went the other way and took the newest
thing, xUnit v3, precisely because the cost of migrating was two files today and forty files in a
month. The migration also removed three dependencies, one of which — Coverlet — would have silently
stopped working under the new test platform anyway.

## Real-life example

The same split shows up in any bank or retailer's platform team: the server runtime is pinned to a
long-term release and changed on a deliberate schedule, while developer tooling tracks current.
Nobody upgrades the runtime under a payments service in its first fortnight, and nobody is still
running a deprecated test runner three years later either.

## Consequences

**Easier:** one supported runtime for the project's life; four direct package references instead of
seven; tests are self-contained executables, which simplifies CI (`dotnet test`, no VSTest host).
`dotnet list package --vulnerable --include-transitive` reports clean.

**Harder:** we are off the SDK template's default path, so the test project's configuration
(`OutputType=Exe`, the `global.json` runner) is hand-written and must be explained rather than
assumed. Code coverage, when we want it, needs the MTP-specific route rather than Coverlet.
`global.json` is now a file that affects everyone's `dotnet test`, including CI's.

**What we would revisit:** pinning the SDK version in `global.json` when CI is set up, so the build
machine and the laptop cannot drift; and re-evaluating .NET 11 or 12 once the Kafka and Postgres
client libraries have shipped validated releases for it.
