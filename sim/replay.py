"""Replay a simulated store-day into a live folder over time, as a store would write it.

Run:
    python -m sim.replay --source data/out/feeds/2026-11-23 --to data/out/live/2026-11-23
                         [--speed 120] [--tick 10] [--from 07:00]

The simulator writes a whole day at once, so the agent would read it in a minute and every alert
would fire together. The replayer changes when the data arrives, never what arrives: each till
export is written whole at its slot, and each cooler log grows by whole lines as its minutes pass,
as a sensor gateway's does (the agent stores only a grown file's new rows, ADR 009). When it
finishes, the live folder is byte for byte the simulator's. It reads the feeds only, never truth/.

Every --tick real seconds the store's clock moves on --tick x --speed seconds. Everything before
--from (the quiet night) is written at once. Two rules keep the compressed day honest:

1. The agent reads a file only once it has stopped changing for its settle time. A tick shorter
   than that settle time plus two of the agent's ticks would keep a cooler log changing for ever.
2. Readings run one tick behind the till: a reading later than an export's slot is written at
   least one tick after that export. In a real store the 07:30 export is read about a minute after
   it is written, fourteen minutes before any reading that could call it missing (the rule's grace
   is 15 minutes). At 120x those 15 minutes last 7.5 seconds, less than the agent's own delay, and
   a reading could reach the cloud first and raise a false missing-export alert.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, time as Time, timedelta, timezone
from pathlib import Path
from typing import Callable

# The only files a store's feed folder holds: <store>/pos/pos_<store>_<YYYYMMDD_HHMM>.csv, an export
# named for its slot in UTC, and <store>/sensors/cooler_<store>_<asset>.csv, a log in time order.
EXPORT_NAME = re.compile(r"^pos_.+_(\d{8}_\d{4})\.csv$")
LOG_NAME = re.compile(r"^cooler_.+\.csv$")


class ReplayError(Exception):
    """The replay will not start: the reason says what to change."""


@dataclass(frozen=True)
class Export:
    """A till export: written whole, under a hidden name and then renamed, at its slot."""

    path: Path  # relative to the feeds folder, e.g. STORE-001/pos/pos_STORE-001_20261123_0730.csv
    slot: datetime
    data: bytes


@dataclass
class Log:
    """A sensor log: its header, then whole lines, appended as their times pass."""

    path: Path
    header: bytes
    rows: list[tuple[datetime, bytes]]
    written: int = 0  # rows written so far


@dataclass(frozen=True)
class Tick:
    """What one tick wrote. Readings up to `readings_until`; exports with a slot up to `clock`."""

    number: int
    clock: datetime
    readings_until: datetime
    exports: int
    readings: int


def load(source: Path) -> tuple[list[Export], list[Log]]:
    """The day's exports and logs, checked: anything else in the folder, or a log out of order, refuses."""
    if not source.is_dir():
        raise ReplayError(f"{source} is not a folder")
    exports: list[Export] = []
    logs: list[Log] = []
    for file in sorted(p for p in source.rglob("*") if not p.is_dir()):
        rel = file.relative_to(source)
        kind = rel.parts[1] if len(rel.parts) == 3 else None
        if kind == "pos" and (m := EXPORT_NAME.match(rel.name)) and file.is_file() and not file.is_symlink():
            slot = datetime.strptime(m.group(1), "%Y%m%d_%H%M").replace(tzinfo=timezone.utc)
            exports.append(Export(rel, slot, file.read_bytes()))
        elif kind == "sensors" and LOG_NAME.match(rel.name) and file.is_file() and not file.is_symlink():
            logs.append(read_log(rel, file.read_bytes()))
        else:
            raise ReplayError(f"{rel}: not a feed file (<store>/pos/pos_*_<YYYYMMDD_HHMM>.csv or <store>/sensors/cooler_*.csv)")
    if not exports and not logs:
        raise ReplayError(f"{source} holds no feed files")
    return exports, logs


def read_log(rel: Path, data: bytes) -> Log:
    lines = data.splitlines(keepends=True)
    if not lines or not lines[-1].endswith(b"\n"):
        raise ReplayError(f"{rel}: empty, or its last line is unfinished")
    rows: list[tuple[datetime, bytes]] = []
    for n, line in enumerate(lines[1:], start=2):
        try:
            at = datetime.fromisoformat(line.split(b",", 1)[0].decode("ascii"))
        except (UnicodeDecodeError, ValueError):
            raise ReplayError(f"{rel} line {n}: does not start with a time") from None
        if at.tzinfo is None:
            raise ReplayError(f"{rel} line {n}: a time without its zone")
        if rows and at < rows[-1][0]:
            raise ReplayError(f"{rel} line {n}: earlier than the line before; a log is replayed in time order")
        rows.append((at.astimezone(timezone.utc), line))
    return Log(rel, lines[0], rows)


def check_target(source: Path, target: Path) -> None:
    # The feeds inside the live folder would make it not empty, which the next check refuses.
    if target.resolve().is_relative_to(source.resolve()):
        raise ReplayError("the live folder must not be inside the simulator's feeds")
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise ReplayError(f"{target} is not empty: remove it, or name a new folder")


def replay(
    source: Path,
    target: Path,
    speed: float,
    tick: float,
    start: Time,
    report: Callable[[Tick], None] = lambda _: None,
    now: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Replays the day; returns how many ticks it took. `now` and `sleep` are the real clock's unless a test gives its own."""
    if not speed > 0 or not tick > 0:
        raise ReplayError("--speed and --tick must be more than 0")
    exports, logs = load(source)
    check_target(source, target)
    times = [e.slot for e in exports] + [at for log in logs for at, _ in log.rows[:1]]
    day = min(times).date() if times else datetime.now(timezone.utc).date()
    step = timedelta(seconds=tick * speed)
    clock = datetime.combine(day, start, tzinfo=timezone.utc)

    for folder in sorted({target / e.path.parent for e in exports} | {target / log.path.parent for log in logs}):
        folder.mkdir(parents=True, exist_ok=True)  # the agent's drop folders exist before anything arrives
    for log in logs:
        (target / log.path).write_bytes(log.header)

    pending = sorted(exports, key=lambda e: e.slot)
    began, number, previous = now(), 0, None
    while pending or any(log.written < len(log.rows) for log in logs):
        due = [e for e in pending if e.slot <= clock]
        pending = pending[len(due):]
        # Rule 2: no reading past the previous tick's clock, nor past the slot of an export written now.
        readings_until = min([previous or clock, *(e.slot for e in due)])
        for export in due:
            write_export(target / export.path, export.data)
        written = sum(append_log(target, log, readings_until) for log in logs)
        report(Tick(number, clock, readings_until, len(due), written))
        number, previous, clock = number + 1, clock, clock + step
        if pending or any(log.written < len(log.rows) for log in logs):
            sleep(max(0.0, began + number * tick - now()))  # on a fixed schedule, so slow writes never add up
    return number


def write_export(path: Path, data: bytes) -> None:
    """Whole or not at all: written under a name the agent's *.csv never matches, then renamed."""
    partial = path.with_name(f".{path.name}.partial")
    partial.write_bytes(data)
    os.replace(partial, path)


def append_log(target: Path, log: Log, until: datetime) -> int:
    """Appends the log's rows up to `until`, in one write of whole lines. Returns how many."""
    start, end = log.written, log.written
    while end < len(log.rows) and log.rows[end][0] <= until:
        end += 1
    if end > start:
        with (target / log.path).open("ab") as fh:
            fh.write(b"".join(line for _, line in log.rows[start:end]))
        log.written = end
    return end - start


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay a simulated store-day into a live folder over time.")
    parser.add_argument("--source", type=Path, required=True, help="The simulator's feeds for one day, e.g. data/out/feeds/2026-11-23.")
    parser.add_argument("--to", type=Path, required=True, help="The live folder the agent reads; must be new or empty.")
    parser.add_argument("--speed", type=float, default=120.0, help="Store seconds per real second (default 120: a day 07:00-24:00 in 8.5 min).")
    parser.add_argument("--tick", type=float, default=10.0,
                        help="Real seconds between writes (default 10); longer than the agent's settle time plus two of its ticks.")
    parser.add_argument("--from", dest="start", type=Time.fromisoformat, default=Time(7, 0),
                        help="Store time (UTC) the replay starts at; everything before it is written at once (default 07:00).")
    args = parser.parse_args(argv)

    def report(t: Tick) -> None:
        print(f"{t.clock:%H:%M}  {t.exports} exports, {t.readings} readings (to {t.readings_until:%H:%M})", flush=True)

    began = time.monotonic()
    try:
        ticks = replay(args.source, args.to, args.speed, args.tick, args.start, report)
    except ReplayError as e:
        print(f"replay: {e}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("replay: stopped; the live folder holds the day up to the last line above", file=sys.stderr)
        return 130
    print(f"replayed in {ticks} ticks, {time.monotonic() - began:.1f} s; {args.to} now matches {args.source}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
