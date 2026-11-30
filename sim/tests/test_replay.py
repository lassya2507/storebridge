"""Tests for the replayer: the live folder ends as the simulator's, and nothing arrives early.

What they protect: a replay that changed the data, or let a reading overtake the export it could
call missing, would make the live demo raise alerts the day never had. Each runs a real simulated
day through the replayer on a fake clock, so a day takes milliseconds.
"""

from __future__ import annotations

import hashlib
import os
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

import pytest

from sim.replay import ReplayError, Tick, load, main, replay
from sim.run import main as simulate

DAY = "2026-11-23"


class FakeClock:
    """`now` and `sleep` for replay(): sleeping moves the clock, and nothing waits."""

    def __init__(self) -> None:
        self.t = 0.0

    def now(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        self.t += seconds


@pytest.fixture(scope="module")
def feeds(tmp_path_factory) -> Path:
    """Two stores' simulated day: the replayer's input, never changed by it."""
    out = tmp_path_factory.mktemp("sim")
    assert simulate(["--seed", "1", "--date", DAY, "--stores", "2", "--out", str(out)]) == 0
    return out / "feeds" / DAY


def hashes(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(root.rglob("*")) if p.is_file()}


def stamp(line: bytes) -> datetime:
    return datetime.fromisoformat(line.split(b",", 1)[0].decode()).astimezone(timezone.utc)


def run(feeds: Path, live: Path, start: time = time(7, 0), speed: float = 1200, tick: float = 6, report=lambda _: None) -> tuple[int, FakeClock]:
    clock = FakeClock()
    ticks = replay(feeds, live, speed, tick, start, report, clock.now, clock.sleep)
    return ticks, clock


def test_a_finished_replay_leaves_exactly_the_simulators_files(feeds: Path, tmp_path: Path):
    before = hashes(feeds)
    ticks, clock = run(feeds, tmp_path / "live")

    assert hashes(tmp_path / "live") == before  # every file, byte for byte, and nothing else (no .partial left)
    assert hashes(feeds) == before              # the source untouched
    assert clock.t == (ticks - 1) * 6           # one tick every 6 real seconds, no sleep after the last


def test_the_day_takes_its_length_over_the_speed(feeds: Path, tmp_path: Path):
    ticks, clock = run(feeds, tmp_path / "live", speed=120, tick=10)
    # 07:00 to the last reading (23:59) is 1,019 store minutes; at 20 store minutes a tick that is
    # 51 ticks, the readings one behind, so 53 ticks counting the first: 520 s, 8 min 40 s.
    assert ticks == 53 and clock.t == 520


@pytest.mark.parametrize("speed, tick", [(120, 10), (1200, 6)], ids=["demo-pace", "real-run-pace"])
@pytest.mark.parametrize("start", [time(7, 0), time(12, 0)], ids=["from-07-00", "from-12-00"])
def test_at_every_tick_nothing_has_arrived_before_its_time_and_nothing_arrives_in_part(feeds: Path, tmp_path: Path, start: time,
                                                                                         speed: float, tick: float):
    live = tmp_path / "live"
    exports, logs = load(feeds)
    source_logs = {log.path: (feeds / log.path).read_bytes() for log in logs}
    previous: list[datetime] = []

    def check(t: Tick) -> None:
        for export in exports:
            here = live / export.path
            assert here.exists() == (export.slot <= t.clock), (export.path, t.clock)
            if here.exists():
                assert here.read_bytes() == export.data  # whole, never part of one
        for path, data in source_logs.items():
            now = (live / path).read_bytes()
            assert data.startswith(now) and now.endswith(b"\n")  # a prefix of whole lines
            rows = now.splitlines()[1:]
            if rows:
                assert stamp(rows[-1]) <= t.readings_until
        if previous:
            assert t.readings_until <= previous[-1]  # readings one tick behind the clock
        assert not list(live.rglob(".*"))  # no half-written export left in view
        previous.append(t.clock)

    run(feeds, live, start=start, speed=speed, tick=tick, report=check)
    assert len(previous) >= 7  # the fewest: from noon in 2-hour ticks


@pytest.mark.parametrize("speed, tick", [(120, 10), (1200, 6)], ids=["demo-pace", "real-run-pace"])
@pytest.mark.parametrize("start", [time(7, 0), time(12, 0)], ids=["from-07-00", "from-12-00"])
def test_every_export_arrives_a_tick_before_any_reading_later_than_its_slot(feeds: Path, tmp_path: Path, start: time,
                                                                           speed: float, tick: float):
    """The false missing-export alert this rules out: a reading past 07:45 reaching the cloud before the 07:30 export."""
    live = tmp_path / "live"
    exports, logs = load(feeds)
    arrived: dict[Path, int] = {}  # export -> the tick it appeared
    seen: dict[Path, int] = {log.path: 0 for log in logs}

    def check(t: Tick) -> None:
        for export in exports:
            if export.path not in arrived and (live / export.path).exists():
                arrived[export.path] = t.number
        for path in seen:
            rows = (live / path).read_bytes().splitlines()[1:]
            store = path.parts[0]
            for row in rows[seen[path]:]:  # the readings this tick wrote
                for export in exports:
                    if export.path.parts[0] == store and export.slot < stamp(row):
                        assert arrived.get(export.path, t.number) < t.number, (row, export.path)
            seen[path] = len(rows)

    run(feeds, live, start=start, speed=speed, tick=tick, report=check)
    assert len(arrived) == len(exports)


def test_the_night_before_the_start_is_there_at_once_and_nothing_after_it(feeds: Path, tmp_path: Path):
    live = tmp_path / "live"
    first: list[Tick] = []
    run(feeds, live, report=lambda t: first.append(t) if not first else None)

    _, logs = load(feeds)
    seven = datetime(2026, 11, 23, 7, 0, tzinfo=timezone.utc)
    assert first[0].clock == seven and first[0].exports == 0
    assert first[0].readings == sum(1 for log in logs for at, _ in log.rows if at <= seven) > 0


def test_an_export_is_written_under_a_hidden_name_then_renamed(feeds: Path, tmp_path: Path, monkeypatch):
    renames: list[tuple[str, str]] = []
    real = os.replace
    monkeypatch.setattr(os, "replace", lambda a, b: (renames.append((Path(a).name, Path(b).name)), real(a, b))[1])

    run(feeds, tmp_path / "live")

    exports, _ = load(feeds)
    assert sorted(b for _, b in renames) == sorted(e.path.name for e in exports)
    assert all(a.startswith(".") and not a.endswith(".csv") for a, _ in renames)  # never matched by the agent's *.csv


def write(root: Path, rel: str, text: str) -> None:
    (root / rel).parent.mkdir(parents=True, exist_ok=True)
    (root / rel).write_bytes(text.encode())


LOG = "timestamp,store_id,asset_id,metric,value\r\n"


@pytest.mark.parametrize("files, reason", [
    ({"STORE-001/pos/notes.txt": "x"}, "not a feed file"),
    ({"STORE-001/incidents.json": "{}"}, "not a feed file"),
    ({"STORE-001/pos/pos_STORE-001_0730.csv": "h\n"}, "not a feed file"),
    ({"STORE-001/sensors/cooler_STORE-001_C1.csv": LOG + "2026-11-23T00:01:00Z,S,C,t,1\r\n2026-11-23T00:00:00Z,S,C,t,1\r\n"},
     "earlier than the line before"),
    ({"STORE-001/sensors/cooler_STORE-001_C1.csv": LOG + "2026-11-23T00:01:00,S,C,t,1\r\n"}, "without its zone"),
    ({"STORE-001/sensors/cooler_STORE-001_C1.csv": LOG + "not a time,S,C,t,1\r\n"}, "does not start with a time"),
    ({"STORE-001/sensors/cooler_STORE-001_C1.csv": LOG + "2026-11-23T00:01:00Z,S,C,t,1"}, "unfinished"),
    ({}, "no feed files"),
], ids=["unknown-file", "answer-key", "export-without-slot", "log-out-of-order", "time-without-zone", "not-a-time",
        "unfinished-line", "empty"])
def test_a_source_it_cannot_replay_faithfully_is_refused(tmp_path: Path, files: dict[str, str], reason: str):
    source = tmp_path / "feeds"
    source.mkdir()
    for rel, text in files.items():
        write(source, rel, text)
    with pytest.raises(ReplayError, match=reason):
        run(source, tmp_path / "live")
    assert not (tmp_path / "live").exists()  # refused before anything was written


def test_it_never_writes_into_a_folder_with_files_or_one_that_holds_the_feeds(feeds: Path, tmp_path: Path):
    used = tmp_path / "used"
    write(used, "keep.txt", "someone's file")
    for target in (used, feeds / "live", feeds.parent):
        with pytest.raises(ReplayError):
            run(feeds, target)
    assert (used / "keep.txt").read_text() == "someone's file"
    assert not (feeds / "live").exists()


@pytest.mark.parametrize("speed, tick", [(0, 10), (120, 0), (-1, 10)])
def test_a_speed_or_tick_of_zero_or_less_is_refused(feeds: Path, tmp_path: Path, speed: float, tick: float):
    with pytest.raises(ReplayError, match="more than 0"):
        run(feeds, tmp_path / "live", speed=speed, tick=tick)


def test_the_command_replays_on_the_real_clock_and_refuses_a_used_folder(feeds: Path, tmp_path: Path, capsys):
    live = tmp_path / "live"
    assert main(["--source", str(feeds), "--to", str(live), "--speed", "200000", "--tick", "0.05", "--from", "07:00"]) == 0
    assert hashes(live) == hashes(feeds)
    assert "now matches" in capsys.readouterr().out

    # Fast as well, so a bug that let it start would finish rather than replay for 8.5 minutes.
    assert main(["--source", str(feeds), "--to", str(live), "--speed", "200000", "--tick", "0.05"]) == 2
    assert "not empty" in capsys.readouterr().err
