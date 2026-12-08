# CLAUDE.md — StoreBridge

Project instructions for Claude Code (loaded automatically): project rules only. Personal preferences live in the git-ignored `CLAUDE.local.md`.

## What this repo is

- StoreBridge connects messy store systems to a cloud service reliably, securely and measurably: forward-deployed engineering, done end to end on a simulated store chain.

## Session start

- Read `PROGRESS.md` (the "Next step" line) before suggesting anything.

## Writing style for every document

- Short. If one sentence does it, don't write three. Prefer updating an existing file to adding one.
- Plain words. No buzzwords, no filler, no restating the obvious.
- Written for an engineer who has not seen this repo: explain the thing, not the process of deciding it.
- These documents record what we built and why, about the system.
- Expand an acronym once, then just use it.

## Engineering principles checklist (apply to every change)

The standing rules in short form. If a step would break one of these, stop and say so.

- [ ] **Verify, never guess.** Versions, package names, APIs, dataset licences and container image
      tags are checked against official sources or the actual environment before being written
      down. Unverified assumptions are flagged, not quietly adopted. Prefer the latest stable
      version compatible with the rest of the project, and revisit anything previously marked
      uncertain. npm packages: exact versions, a committed lock file, `npm ci`, and the newest
      release at least 7 days old, unless a fix we need is newer (ADR 016).
- [ ] **Evidence over assertion.** Only numbers we measured appear in the docs, each with the
      command that produced it. Unknowns are marked `[fill in]`. Negative results are reported.
- [ ] **Evaluation-driven.** Once synthetic data exists, every rule and agent behaviour is scored
      against labelled ground truth (precision, recall, time to detect), tuned on some seeds and
      evaluated on held-out seeds. The simulator never grades its own homework.
- [ ] **Explain the engineering.** Plain language first, then the technical term. Say what each
      file and component is for, and why it is necessary.
- [ ] **Clean and production-minded.** Readable, secure, maintainable. No duplicate files, no
      abstraction that is not paying for itself, no tests that assert nothing meaningful. Review
      simplification opportunities as the codebase grows, without deleting working behaviour.
- [ ] **Break it on purpose.** For anything that produces ground truth or guards data, inject a
      plausible bug and confirm a test fails. For statistical tests, also check across seeds that
      correct code always passes and the bug always fails. A test never seen failing proves nothing.
- [ ] **Small, reviewable iterations.** One change at a time; show the diff and the exact command
      that verifies it; run the full test suite after every change. Every bug fixed gets a test
      that would have caught it.
- [ ] **Verify before modifying; ask before anything disruptive.** Read the current state first.
      Proposed work is never reported as completed work.
- [ ] **Traceable.** Every non-trivial decision gets an ADR (architecture decision record) in
      `docs/decisions/NNN-title.md`: context, decision, alternatives, why, a real-life example.
      Every session updates `PROGRESS.md` (built / measured / learned / broke / next step); new
      concepts go in `docs/concepts.md`. Reuse these files rather than creating new ones. The
      repository must let a fresh session reconstruct progress without guessing.
- [ ] **Safe to publish.** Before every commit: `git status`, and confirm no private file, `.env`,
      credential or personal identifier is staged. See "Before every commit" below.

## The project in one paragraph

A synthetic store chain (Python simulator) produces the data a real store would: POS (checkout) CSV exports, a scheduling REST API, cooler temperature sensors over MQTT, and task webhooks, plus labelled incidents that act as ground truth. An **edge agent** (.NET 10 Worker Service in Docker, running "in the store") pulls from those sources through connectors, maps them to one canonical event format, quarantines bad rows, and stores events in a SQLite outbox until they are safely sent. Events go to Kafka locally (Azure Event Hubs' Kafka endpoint in the cloud). A **cloud service** (ASP.NET Core) de-duplicates, stores events in PostgreSQL with row-level security, and runs alert rules. **SignalR** pushes alerts live to a **React + TypeScript dashboard**. A **Store Ops Agent** (LLM with tools, guardrails and manager approval) answers questions and proposes actions; the same tools are exposed over **MCP**. **Evals run in CI** on every commit.

## Stack and why (one line each)

- **C# / .NET 10 (LTS)**: store back-office PCs often run Windows; strong Azure SDKs; long-term support. Modern .NET is cross-platform and open source.
- **Python, only for the simulator and eval scripts**: quick to write, and it stands in for the customer's own (non-.NET) systems.
- **SQLite for the edge agent's outbox**: one program's data on its own disk, so a library and one file, not a database server to run in every store (ADR 011).
- **Kafka locally, Event Hubs Kafka endpoint in Azure**: the same client code works for both. Event Hubs' Kafka endpoint needs Standard tier or above.
- **PostgreSQL**: mature, open source and offered as a managed service on Azure; row-level security (RLS) gives tenant isolation.
- **React + TypeScript**: types catch the page's mistakes at build time, and React escapes text by default (XSS).
- **Docker Compose**: one-command demo. Kubernetes only as a stretch (install manifests for a customer's private cloud).

## Scope tiers

- **Must**: simulator with labelled incidents; edge agent (file-drop + REST connectors, mapping, quarantine, outbox); Kafka; cloud service (dedupe, rules, Postgres with RLS); SignalR dashboard; chaos tests (Wi-Fi drop, duplicate/partial files, renamed columns).
- **Should**: Azure deployment; sign-in and roles; alert evals in CI; Store Ops Agent (tools, guardrails, approval, tracing) with agent evals; MCP server; MQTT sensor + webhook connectors; load test 50 → 500 stores; security checklist pass; field kit docs.
- **Could**: store floor map on the dashboard (simple spatial layer); Kubernetes manifests for private-cloud installs; LLM mapping suggester for unknown CSVs; shift-handoff memory for the agent.
- **Won't**: real customer data; building vision or robotics models.

## Non-negotiable engineering rules

- The edge agent makes **outbound connections only**. Store IT should never need to open an inbound port.
- **Never lose or duplicate an event**: outbox + idempotency keys + idempotent consumers.
- **Never drop bad data silently**: quarantine it, count it, alert on it.
- **Secrets never in code or git.** `.env` is git-ignored; Azure uses Key Vault and managed identity.
- **Every external input is untrusted**: files, API responses, webhook bodies, LLM tool outputs.
- **The LLM never writes without a human approval step.** Read tools are scoped to one store.

## Security checklist (apply where relevant; otherwise write "N/A because …")

| Check | Where it applies here |
| --- | --- |
| SQL injection | Parameterized queries / EF Core everywhere; agent tools never build raw SQL from model text |
| Cross-site scripting (XSS) | React escapes by default; never use `dangerouslySetInnerHTML` with event text |
| CSRF | Only if we use cookie auth; then anti-forgery tokens or SameSite cookies |
| File upload validation | POS file drops: size limit, type/extension check, encoding, row limits, quarantine |
| Broken object-level authorization (BOLA) | A user from store A can never read store B (API check + RLS + tests) |
| Rate limiting | ASP.NET Core rate limiter on public endpoints and the agent |
| JWT secrets | Signing keys in Key Vault; fail closed on any token error |
| API secrets server-side | LLM and Event Hubs keys never reach the browser |
| Password hashing | N/A if sign-in goes through Microsoft Entra ID (we store no passwords) |
| Multi-factor authentication | Enforced by the identity provider |
| CORS | Allow only the dashboard's origin |
| No auth tokens in localStorage | Use the identity provider's recommended pattern (httpOnly cookies / backend-for-frontend) |
| Server-side permission checks | Every endpoint checks role and store, never just the UI |
| Row-level security (RLS) | Postgres policies per store/tenant |
| Webhook signature verification | HMAC check + timestamp to block replays |
| SSRF | Any configurable URL (webhooks, connector endpoints): https only, resolve and block private IPs, fail closed |
| Exposed source maps | Disable in production builds |
| Default credentials | Change Postgres, MQTT broker and Kafka defaults; no `admin/admin` in compose files |
| Sensitive data in logs | No employee names, tokens or raw payloads in logs; hash IDs |
| Vulnerable dependencies | Dependabot; `dotnet list package --vulnerable`; `npm audit` in CI |

## Agentic AI concepts, in priority order for this project

1. **Tool design**: small, typed, read-only tools scoped to one store; one write tool ("create task") that needs approval.
2. **Evals for agents**: score answers *and* trajectories (right tools, cites events, refuses cross-store asks).
3. **Guardrails and permissions**: role-based access (associate vs manager), store scoping, max steps.
4. **Observability and tracing**: OpenTelemetry trace per agent run, every step visible.
5. **Human-in-the-loop**: anything that changes the store waits for a manager's approval.
6. **Context engineering**: give the model only this store's relevant events, not everything.
7. **Harness engineering**: where the agent runs, what it can touch, timeouts.
8. **Loop engineering**: when to call the model again and when to stop (step budget, done criteria).
9. **Memory architecture**: optional shift-handoff notes, with an expiry.
10. **Orchestration patterns**: a single agent is enough here; explain why not a swarm.

## The four forward-deployed engineering (FDE) skills this project exercises

1. **Protocol integration**: MCP and structured tool calling to reach store systems safely.
2. **Evaluation engineering**: automated evals in CI measuring grounding, hallucination, alert precision/recall and latency on every commit.
3. **Enterprise security**: private networking options, role-based access control (RBAC), data residency notes, the checklist above.
4. **High-velocity prototyping**: turn a vague store problem into a working, tested slice in days.

## Evals (what "good" means)

- **Alert eval**: compare alerts with the simulator's labelled incidents → precision, recall, time to detect.
- **Agent eval**: 25+ questions with known answers → correctness, every claim cites an event, refuses cross-store requests, tool-call trajectory checks, p95 latency.
- Run both in GitHub Actions on every pull request; fail the build below agreed thresholds.
- **Don't let the simulator grade its own homework.** Tune rules on some seeds; evaluate on held-out seeds and at least one incident variant never used for tuning. Write the thresholds down before running. Report confidence intervals, the incidents we miss, and negative results.

## Before every commit

- This repo is public. Run `git status` and check that nothing from `CLAUDE.local.md` or `private/`, no `.env`, secret or personal identifier is staged, in files or in the commit message.
- Label all simulated data as simulated.
- No code or data the project does not own.

## Repo layout (planned; keep this section current)

- `src/EdgeAgent/` — the edge agent (runs in the store); `src/CloudService/` — the cloud service: reads Kafka, stores in PostgreSQL, its schema in `Storage/Schema/NNN_name.sql` (ADR 013), its alert rules in `Alerts/AlertRules.cs` (ADRs 014, 015), the dashboard's server in `Dashboard/` (ADR 016: `serve`, logged in as `storebridge_reader`: the API, and the live hub rung by PostgreSQL's notices from `Storage/Changes.cs`); each service's spans in its `Tracing.cs` (ADR 020: one trace per file read, kept in the outbox, the Kafka header and the cloud's tables)
- `src/dashboard-web/` — the dashboard page (React + TypeScript, Vite; ADR 016): built into `src/CloudService/wwwroot/` (git-ignored), its tests beside the code (Vitest)
- `tests/` — xUnit tests, one project per service; `tests/CloudService.Tests` needs Docker (Testcontainers starts the pinned PostgreSQL)
- `tools/` — developer scripts: mutation testing, running the real agent and cloud service on simulator output, checking the containers, the demo in a real browser (`demo_check.py`)
- `compose.yaml` — the agent, the simulated scheduling API, one Kafka broker, PostgreSQL, the cloud service (its schema set first by a one-shot `cloud-migrate`, ADR 013) and the dashboard (`serve`, the only published port: 127.0.0.1:8080; ADR 016): read-only feeds, a state volume, all locked down, Docker's init as PID 1 (ADR 007); Kafka's and PostgreSQL's memory limits as measured (ADRs 011, 013); `src/*/Dockerfile` builds each .NET image (the cloud's builds the page in a Node stage)
- `compose.demo.yaml` — added on top for the live demo: the replayer (ADR 017) writes the day into an in-memory volume the agent reads
- `kafka/log4j2.yaml` — Kafka's logging, to standard output only (its read-only container would keep log files in memory)
- `infra/` — Azure as Bicep (ADR 019): `main.bicep` makes the resource group `rg-storebridge`, `storebridge.bicep` what goes in it (Event Hubs Standard, two event hubs, a send-only and a read-only key; Application Insights on a Log Analytics workspace capped at 0.1 GB a day, ADR 020); made at the start of a session, deleted at its end
- `sim/` — Python store-chain simulator (`--held-out` adds the faults kept out of tuning, `--stuck-defrost` the one never tuned on), the simulated scheduling API (`sim/scheduling_api.py`), the alert evaluation (`sim/eval_alerts.py`), the replayer that delivers a day over time (`sim/replay.py`, ADR 017)
- `data/out/` (git-ignored) — `feeds/` the agent reads, `systems/` the scheduling API serves, `truth/` the answer key
- `data/agent-state/` (git-ignored) — the real run's agent state: `outbox.db` and each run's log
- `docs/decisions/` — ADRs (`NNN-title.md`); `docs/demo-plan.md` — what the finished demo shows
- `PROGRESS.md` — session log and next step

## Commands (fill in as they exist)

- Start everything: `cp .env.example .env`, set its five secrets, then `docker compose up --build` (agent, scheduling API, Kafka, PostgreSQL, cloud service, dashboard at http://127.0.0.1:8080, signed in as STORE-001 with `DASHBOARD_STORE_KEY`); every `docker compose` command needs them set
- The live demo (the day replayed at 120x, 8 min 40 s): `docker compose -f compose.yaml -f compose.demo.yaml down -v`, then `docker compose -f compose.yaml -f compose.demo.yaml up --build`, then open http://127.0.0.1:8080
- The demo in a real browser (11 checks, about 3.5 minutes; Docker, Google Chrome, `npm ci` in `src/dashboard-web`): `python3 -I tools/demo_check.py "$PWD"`
- Check the containers (30 checks, about 5 minutes): `python3 -I tools/docker_check.py "$PWD"`
- CI: `.github/workflows/ci.yml` runs six jobs on every push (tests, the dashboard page with `npm audit`, the demo in Chrome, container checks, the real run, the alert evaluation on held-out seeds); results in the repo's Actions tab or `gh run list`
- Python packages: `python -m pip install -r requirements-dev.txt`
- .NET tests: `dotnet test` (Docker must be running for the cloud service's tests)
- Cloud schema and role passwords, as the database's admin: `ConnectionStrings__Admin=<admin connection string> CloudService__Database__IngestPassword=<16+ chars> CloudService__Database__ReaderPassword=<16+ chars> dotnet run --project src/CloudService -- migrate`
- Dashboard server (ADR 016; refuses any login but `storebridge_reader`): `ConnectionStrings__Reader=<reader connection string> CloudService__Dashboard__StoreKeys__STORE-001=<16+ chars> CloudService__Dashboard__KeysFolder=<folder> dotnet run --project src/CloudService -- serve` (add `CloudService__Dashboard__AllowInsecureHttp=true` for plain HTTP on 127.0.0.1, and `CloudService__Dashboard__PageFolder=src/CloudService/wwwroot` to serve the built page)
- Dashboard page (Node 26, from `src/dashboard-web`): `npm ci`, then `npm test`, `npm run lint`, `npm run build` (fails on a source map), `npm audit`; `npm run dev` forwards `/api` and `/hub` to a serve on `ASPNETCORE_URLS=http://127.0.0.1:5080`. New packages: exact versions, locked with `npm install --before=<7 days ago>`
- Python tests: `.venv/bin/python -m pytest sim/tests/` (`SIM_TEST_SEED=7` reruns the rate tests on seed 7)
- Simulator: `.venv/bin/python -m sim.run --seed 1 --date 2026-11-23 --stores 1`
- Replay the day over time (ADR 017; into a new or empty folder; 120x from 07:00 by default, 8 min 40 s): `.venv/bin/python -m sim.replay --source data/out/feeds/2026-11-23 --to data/out/live/2026-11-23`
- Refit the dunnhumby profile: `.venv/bin/python -I sim/profiles/fit_dunnhumby.py data/raw/dunnhumby-complete-journey`
- Re-measure the UCI Online Retail II profile: `.venv/bin/python -I sim/profiles/inspect_online_retail.py <xlsx> sim/profiles/online_retail_ii.profile.json`
- Scheduling API alone: `SCHEDULING_CLIENT_ID=edge-agent SCHEDULING_CLIENT_SECRET=<16+ chars> .venv/bin/python -m sim.scheduling_api --data data/out/systems/2026-11-23` (fault flags: `--fail-every`, `--rate-limit`, `--token-ttl`)
- Real run (47 pass/fail checks, about 5 minutes; needs Docker for its Kafka and PostgreSQL): the real agent on the simulated store-day, killed mid-read and restarted, through a hung link to the faulty API, a till file left cut off mid-row and one with a renamed column, then Kafka stopped and paused with the agent killed and stopped mid-send; then the real cloud service reads the topic, killed mid-batch and restarted; then the day replayed over time through a fresh agent and consumer (run 5); each event and alert in its file's trace (ADR 020): `python3 -I tools/run_agent.py "$PWD"`
- Azure (ADR 019; Azure CLI signed in with `az login`, `az bicep install`): preview `az deployment sub what-if --location northcentralus --template-file infra/main.bicep`; create `az deployment sub create --name storebridge --location northcentralus --template-file infra/main.bicep`; the keys into `.env.azure` (git-ignored, never printed) with the one-line command in ADR 019; the real run against it `python3 -I tools/run_agent.py "$PWD" --event-hubs .env.azure` (every run but run 3; both event hubs must be new; spans go to Application Insights and the run ends by finding a till file's trace there, up to 15 minutes more); at the end of every session, the workspace for good, then the group (ADR 020): `az monitor log-analytics workspace delete --resource-group rg-storebridge --workspace-name "$(az monitor log-analytics workspace list --resource-group rg-storebridge --query '[0].name' --output tsv)" --force --yes && az group delete --name rg-storebridge --yes && az group exists --name rg-storebridge` (prints false)
- Mutation testing (inject bugs, check a test catches each): `python3 -I tools/mutate.py "$PWD" [target ...]`; the targets `real-run-sender real-run-publisher real-run-consumer real-run-replay real-run-trace-publisher real-run-trace-consumer` put each bug through the real run instead (about 5 minutes a bug); the `cloud-*` and `trace-cloud-*` targets need Docker; the `page-*` targets run the page's lint, tests or build
- Evals (ADRs 014, 015; Docker and the .NET SDK; results in `data/eval/`): `python3 -I sim/eval_alerts.py "$PWD" tune` (seeds 1–25, every candidate N, about 5 minutes) and `python3 -I sim/eval_alerts.py "$PWD" held-out` (seeds 26–45, never tuned on, at the N in `src/CloudService/appsettings.json`, exit 1 below the targets, about 3.5 minutes); what the rules find in a database: `ConnectionStrings__Ingest=<…> dotnet run --project src/CloudService -- rules`
