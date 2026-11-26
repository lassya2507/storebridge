# 007 — Run the agent with read-only feeds, a state volume and a locked-down container

- **Date:** 2026-11-25
- **Status:** accepted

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

## Alternatives considered

- **Mount all of `data/out/`** and trust the agent to read only `feeds/`: one wrong path setting
  away from the answer key. Not mounting it means it does not exist inside the container.
- **A host folder for state** (bind mount): easier to look at from the Mac, but file ownership
  differs between macOS, Linux and Windows hosts. A named volume behaves the same everywhere.
- **`docker run` with flags** instead of Compose: the settings would live in a shell command
  nobody can review. Compose is one reviewed file, and item 4 adds Kafka to it.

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

**Harder:** reading the agent's output needs `docker compose exec` (or a copy out of the volume).
The drop folder path names one simulated date; a real store has one fixed folder.

**At 500 stores:** the same Compose file per store PC, with the store's folder and ID as settings.
Images still build for linux/arm64 only; store PCs probably need linux/amd64 (a CI task).
