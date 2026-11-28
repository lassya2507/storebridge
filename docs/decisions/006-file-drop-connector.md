# 006 — File-drop connector: read-only folder, a ledger, and "finished" judged from outside

- **Date:** 2026-11-25
- **Status:** accepted; where the ledger is kept (decision 1) replaced by 011: it is a table in `outbox.db`

## Context

A till writes CSV exports into a folder and never says when one is finished. The agent must read
each finished file once, never a half-written one, and never lose or double-count a row. The folder
belongs to the till's software and, in Docker (3c), is mounted read-only, so the agent cannot move
or rename anything in it.

## Decision

1. **Never change the drop folder.** The agent keeps its own **ledger** (JSON Lines, in its state
   folder) of each file's outcome: path, size, modified time, SHA-256, and what happened.
2. **A file is ready** when its size and modified time have not changed for `SettleSeconds` on the
   agent's own clock **and** it ends with a newline. Without the newline it waits
   `UnterminatedAfterSeconds`; then everything before the last newline is read and only the
   unfinished last row is quarantined.
3. **Links are refused** and **zero-byte entries are never opened** (a named pipe looks like an
   empty file and would block forever).
4. **Order:** read the bytes once → fingerprint → parse → store lines and quarantine → only then
   write the ledger entry. The ledger is a shortcut; the idempotency keys are the duplicate guard.
5. **Processed and Duplicate are final.** Rejected, too large, refused and empty files are retried
   after a restart, which is when a fixed setting takes effect.
6. A cut-off row is **resolved** on a re-read only if the file still starts with the exact bytes
   that came before the cut. Quarantined rows carry a key (store, file, row, content, reason).

## Alternatives considered

- **Move files to archive/ and error/ folders**, the classic drop pattern: needs write access to a
  folder we do not own, and breaks the read-only mount.
- **FileSystemWatcher events**: unreliable on Docker bind mounts and network shares, and fire many
  times during one write, so a stability check is needed anyway.
- **Try to open the file exclusively** as the "finished" test: Linux file locks are advisory, so it
  succeeds mid-write.
- **Require the till to write `.tmp` and rename**: the only certain signal, but we cannot demand it
  of every POS vendor. It can be added later as a per-store option.
- **Rewrite the ledger as one JSON file**: a crash mid-rewrite loses every entry; appending loses
  at most the last line, which is cut off at startup.

## Why (the short version)

We cannot see inside the till, so "finished" is judged from outside: unchanged for a while and
ending in a newline. Mistakes are made rare, visible and self-correcting rather than impossible:
a cut row is quarantined, never accepted with a wrong value, and resolved when the file is
completed. The agent writes only to its own folder, and marks a file done only after its rows are
stored, so a crash means re-reading a file, never losing one.

## Real-life example

A warehouse's goods-received book: one line per delivery, written after the goods are shelved, and
the delivery note numbers (our idempotency keys) stop double-booking if a line is torn out. A bank
importing statement files from a share it does not own keeps its own "already imported" list and
never deletes the bank's files.

## Consequences

**Measured** (`python3 -I tools/run_agent.py "$PWD"`, 2026-11-25): the real agent read the seed-1
store-day, 29 files and 9,214 rows, with 0 quarantined, exit code 0 on SIGTERM; a restart read
nothing again. `python3 -I tools/mutate.py "$PWD"`: 50 injected bugs, 50 caught.

**Easier:** resent, appended and cut-off files are all handled without store IT touching anything.
A wrong setting (time zone, missing folder) stops the agent at startup with a clear message.

**Harder:** the drop folder grows forever; cleaning it is the till's or store IT's job. A till
pausing exactly between rows for longer than the settle time is read early; the re-read and keys
cover it. A file swapped for a link between scan and read would be followed; the read-only mount
is the backstop. The forced write to disk (`fsync`) has no unit test.

**Item 4:** the ledger and the store move into one SQLite database written in one transaction;
quarantine keys get a uniqueness rule there, so repeated bad rows are kept once.

**At 500 stores:** each store's agent scans only its own folder. Settle times per till vendor
become configuration, measured during each pilot.
