# 010 — The REST connector: tokens, retries and incremental sync for the scheduling API

- **Date:** 2026-11-27
- **Status:** accepted; how the sync state is saved (decision 3) replaced by 011: with each page, in one transaction;
  a bad item's content is kept whole, not cut at 2,000 characters (012)

## Context

The store's staff schedule lives in a vendor's REST API, not in files. Like real vendor APIs, the
simulated one (`sim/scheduling_api.py`) issues tokens that expire, returns results in pages, answers
429 "slow down" when called too fast, and has bad moments (503). The agent must pick up every change
to a shift, store each version once, and never let a slow API hold up the till and cooler data.

## Decision

1. **Tokens**: the OAuth 2.0 client-credentials grant (client ID and secret in, bearer token out).
   One token is shared, renewed shortly before it expires (a tenth of its life, at most 30 s
   early), and once more if the API answers 401. A second 401 is returned as a failure.
2. **Retries**: Microsoft's standard resilience handler: 3 retries with exponential backoff and
   jitter, `Retry-After` honoured, a 10 s limit per attempt and 30 s in total, and a circuit
   breaker. Redirects are not followed, and answers over 1 MiB are refused. The library's timeout
   events are logged as warnings: a poll that fails is one error, logged by the Worker.
3. **Incremental sync**: ask for changes since the watermark (the latest `updated_at` stored, on the
   API's clock) minus a 5-minute lookback. Versions the overlap returns again are recognised by key
   and skipped. Pages are keyset-paged by (`updated_at`, `shift_id`). Each page is stored, then the
   state saved (temp file, then rename). A poll stops at a page limit and the next resumes at its
   saved cursor. A page out of order is refused, because the watermark is only safe if order holds.
4. **Untrusted input**: every field is checked; a bad item is quarantined, keyed by its content and
   reason, never dropped. Staff IDs never reach the logs.
5. **Isolation**: the Worker starts each connector's poll without waiting for one still busy from
   an earlier tick, so an API in backoff never delays the file feeds.
6. **Secrets and transport**: the client secret comes from the environment (`.env`, git-ignored;
   Compose refuses to start without it). `https` is required unless `AllowInsecureHttp` is set,
   which only the simulator's private Docker network uses.

## Alternatives considered

- **A hand-written retry loop**: backoff, jitter, `Retry-After`, timeouts and a circuit breaker are
  each easy to get subtly wrong; Microsoft's handler is the documented standard and is tested.
- **Download everything each poll**: simplest, but every poll re-stores the whole schedule, and
  across 500 stores multiplies the vendor's load by every poll.
- **Offset paging** (`page=2`): an edit during paging shifts every later page, so shifts are skipped
  or repeated. A keyset cursor marks a position that edits cannot move.
- **A watermark on the agent's clock**: the store PC's clock and the vendor's disagree; the API's
  own `updated_at` cannot drift from the data it describes.
- **One loop polling connectors in turn** (what we had): a real run showed a 30 s API backoff
  stopping every till file from being read.

## Why (the short version)

Ask only for what changed, with a little overlap for late writes, and let the keys absorb the
overlap. Let a proven library handle the waiting and retrying. Treat the API's answers as untrusted.
And keep each source in its own lane, so one bad vendor never stalls the rest of the store.

## Real-life example

A banking app syncing transactions: it asks "what changed since my last sync", pages through the
answer, waits when the bank says slow down, signs in again when its session expires, and a slow
bank never freezes the rest of the app.

## Consequences

**Measured** (2026-11-27):

- `SchedulingSetupTests`: with retries set 10 ms apart, a 429 carrying `Retry-After: 1` waited at
  least 0.9 s, so the header is honoured; tokens were requested twice (start, and after the 401).
- `python3 -I tools/run_agent.py "$PWD"` (18:05 EST): the real agent and API over HTTP, faults on,
  **18/18 checks**. Run 1 rode out 429 ×2 and 503 ×2 with no failed poll. In run 2 the API's link
  went quiet: a poll was stuck after 13.4 s and failed at 33.5 s (the 30 s total timeout), a till
  export dropped mid-hang was read 4 s later, and the shift cancelled during the outage arrived
  6.6 s after a fresh API came back (401 once, then a new token). 17 → 18 versions, no key twice.
- `python3 -I tools/docker_check.py "$PWD"`: 16/16, the 17 shifts arriving over the Compose network.

Three faults were found only by running the real thing:
- the retry settings overload throws when its configuration section is absent, as in production;
- the in-turn Worker loop starved the file feeds;
- one outage logged four errors, because the library logs every timeout as an error.

Each now has a unit test (mutations U7, W3, U8). The real run is a CI job too: with U7 or W3 put
back it fails (16 and 2 checks), so a fourth such fault would turn the build red.

**Harder:** the secret is an environment variable, which `docker inspect` shows; Docker secrets or
Azure Key Vault replace it in the Should tier. A quarantined item is remembered with the watermark's
time, since its own time may be the bad field.
