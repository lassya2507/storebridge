# 007 — Run the agent with read-only feeds, a state volume and a locked-down container

- **Date:** 2026-11-25
- **Status:** accepted; decision 4 (an init as PID 1) added 2026-11-28

## Context

ADR 001 put the agent in a container. Now it reads real files, so the container decides what it can
touch: the till's folder (read, never change), its own state (write), and nothing else. The
simulator's answer key sits next to the feeds on disk and must not be reachable at all.

## Decision

A Compose file (`compose.yaml`) runs the agent with:

1. `./data/out/feeds` mounted read-only at `/feeds`; `truth/` is not mounted.
2. A named volume for `/var/lib/storebridge`, created in the image owned by the non-root user.
3. A read-only image filesystem (`read_only`, with `/tmp` in memory), all Linux capabilities dropped,
   `no-new-privileges`, and no published ports.
4. `init: true`: Docker's init (tini) is PID 1 and runs the agent under it. Linux ignores signals
   that PID 1 has no handler for, and .NET ends a crashed process with one of those (SIGABRT), so
   the agent as PID 1 could not crash. Under the init, a crash ends the container and the restart
   policy can act.

## Alternatives considered

- **Mount all of `data/out/`** and trust the agent to read only `feeds/`: one wrong path setting
  away from the answer key. Not mounting it means it does not exist inside the container.
- **A host folder for state** (bind mount): easier to look at from the Mac, but file ownership
  differs between macOS, Linux and Windows hosts. A named volume behaves the same everywhere.
- **`docker run` with flags** instead of Compose: the settings would live in a shell command
  nobody can review. Compose is one reviewed file, and item 4 adds Kafka to it.
- **Catch the crash in `Program.cs` and return an exit code** (instead of the init): covers an
  exception that reaches `Main`, not one on another thread or a runtime failure. The init covers all.
- **tini installed in the image:** would also work outside Compose (Kubernetes has no `init`
  setting), but it is one more package to pin and patch. Revisit with the Kubernetes manifests.

## Why (the short version)

The safest permission is the one the container never gets. The answer key is not hidden from the
agent, it is absent. The feeds and the image cannot be written even by a bug. The agent can write
only its own volume, as a non-root user with no special privileges, and nothing can connect in.

## Real-life example

A contractor given a visitor badge to one storeroom: they can look at the shelves but not move
stock, they keep their notes in their own locker, and the doors they have no badge for do not open.

## Consequences

**Measured** (`python3 -I tools/docker_check.py "$PWD"`, 2026-11-25): 13/13 checks pass from a
clean volume: 29 files and 9,214 rows read about 65 s after start, non-root (uid 1654), no
capabilities, feeds and image read-only, answer key absent, exit code 0 on stop, a restart reads
nothing again; 41–84 MiB of memory. Breaking each of the three main guarantees on purpose (answer
key mounted, feeds writable, image writable) made its check fail.

**Found on the way:** with the settle time equal to the 30 s tick, files waited a third tick; the
default settle is now 20 s. The first read-only-image check probed `/app`, which a non-root user
cannot write anyway, so it passed with the protection off; it now probes the user's home.

**Found 2026-11-28 (decision 4):** the first startup error ever run in the container (the outbox
refusing a state folder in memory, ADR 011) never ended: the agent, PID 1, spun at 100% CPU
(`docker stats`: 100.29%), still "running" more than 3 minutes after the exception, so the restart
policy never fired. Any startup error would have done the same. With `init: true` the container
exits with code 134 within 2 s. `docker_check.py` checks it; with `init` taken out, that check fails
and the other 17 pass.

**Harder:** reading the agent's output needs `docker compose exec` (or a copy out of the volume).
The drop folder path names one simulated date; a real store has one fixed folder.

**At 500 stores:** the same Compose file per store PC, with the store's folder and ID as settings.
Images still build for linux/arm64 only; store PCs probably need linux/amd64 (a CI task).
