"""The simulated rota, and the scheduling API that serves it (called directly, and once over HTTP)."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from collections import Counter
from datetime import date, datetime
from pathlib import Path

import pytest

from sim.run import stream
from sim.schedule import EMPLOYEES_PER_STORE, ROTA, build_shifts, write_shifts
from sim.scheduling_api import SchedulingApi, serve

DAY = date(2026, 11, 23)
STORE = "STORE-001"
CLIENT, SECRET = "edge-agent", "a-test-secret-of-32-characters!!"


def shifts_for(seed: int) -> list[dict]:
    return build_shifts(stream(seed, f"{STORE}:schedule"), DAY, STORE)


# --- the rota -------------------------------------------------------------------------

@pytest.mark.parametrize("seed", range(1, 21))
def test_rota_is_consistent(seed: int):
    shifts = shifts_for(seed)
    rota_size = sum(count for *_, count in ROTA)
    cancelled = [s for s in shifts if s["status"] == "cancelled"]
    working = [s for s in shifts if s["status"] == "scheduled"]

    assert len({s["shift_id"] for s in shifts}) == len(shifts)
    assert 1 <= len(cancelled) <= 2 and len(shifts) == rota_size + len(cancelled)
    # Nobody works two shifts in a day, and only people on the books are rostered.
    assert len({s["employee_id"] for s in shifts}) == len(shifts) <= EMPLOYEES_PER_STORE
    for c in cancelled:
        cover = [w for w in working if (w["role"], w["starts_at"], w["ends_at"]) == (c["role"], c["starts_at"], c["ends_at"])
                 and w["updated_at"] > c["updated_at"]]
        assert cover, f"{c['shift_id']} was cancelled and never covered"
    for s in shifts:
        starts, ends = datetime.fromisoformat(s["starts_at"]), datetime.fromisoformat(s["ends_at"])
        assert starts.tzinfo is not None and starts < ends
        assert datetime.fromisoformat(s["updated_at"]) < starts  # every change lands before the shift


def test_the_rota_depends_on_the_seed():
    # Same seed, same rota is covered by test_generator's byte-for-byte check of the whole output.
    assert shifts_for(3) != shifts_for(4)


# --- the API --------------------------------------------------------------------------

class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    systems = tmp_path / "systems"
    write_shifts(systems / STORE / "shifts.json", DAY, STORE, shifts_for(1))
    # A decoy one level up: only the store-ID check stops /v1/stores/../shifts from serving it.
    write_shifts(tmp_path / "shifts.json", DAY, "DECOY", shifts_for(2))
    return systems


def api_for(data_dir: Path, **options) -> tuple[SchedulingApi, Clock]:
    clock = Clock()
    return SchedulingApi(data_dir, CLIENT, SECRET, clock=clock, **options), clock


def token(api: SchedulingApi, secret: str = SECRET) -> tuple[int, dict]:
    body = f"grant_type=client_credentials&client_id={CLIENT}&client_secret={secret}".encode()
    status, _, payload = api.handle("POST", "/oauth/token", {}, {}, body)
    return status, payload


def get(api: SchedulingApi, bearer: str | None, **query: str) -> tuple[int, dict, dict]:
    headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
    return api.handle("GET", f"/v1/stores/{STORE}/shifts", {k: [v] for k, v in query.items()}, headers, b"")


def every_page(api: SchedulingApi, bearer: str, **query: str) -> list[dict]:
    items, cursor = [], None
    while True:
        status, _, page = get(api, bearer, **query, **({"cursor": cursor} if cursor else {}))
        assert status == 200, page
        items += page["data"]
        if not (cursor := page["next_cursor"]):
            return items


def test_there_are_no_default_credentials(data_dir: Path):
    with pytest.raises(ValueError):
        SchedulingApi(data_dir, CLIENT, "short")


def test_a_wrong_secret_gets_no_token(data_dir: Path):
    api, _ = api_for(data_dir)
    assert token(api, secret="x" * 32)[0] == 401
    assert token(api)[0] == 200


def test_shifts_need_a_token_and_the_token_expires(data_dir: Path):
    api, clock = api_for(data_dir, token_ttl=60)
    assert get(api, None)[0] == 401
    assert get(api, "made-up")[0] == 401
    bearer = token(api)[1]["access_token"]
    assert get(api, bearer)[0] == 200
    clock.now += 60
    status, headers, body = get(api, bearer)
    assert (status, body["error_description"]) == (401, "the access token expired")
    assert "invalid_token" in headers["WWW-Authenticate"]


def test_paging_returns_every_shift_once_in_change_order(data_dir: Path):
    api, _ = api_for(data_dir, page_size=4)
    items = every_page(api, token(api)[1]["access_token"])
    assert sorted(s["shift_id"] for s in items) == sorted(s["shift_id"] for s in shifts_for(1))
    assert [(s["updated_at"], s["shift_id"]) for s in items] == sorted((s["updated_at"], s["shift_id"]) for s in items)


def test_updated_since_returns_only_later_changes(data_dir: Path):
    api, _ = api_for(data_dir)
    calls = [s for s in shifts_for(1) if s["updated_at"].startswith("2026-11-23")]
    since = min(s["updated_at"] for s in calls)
    items = every_page(api, token(api)[1]["access_token"], updated_since=since)
    assert {s["shift_id"] for s in items} == {s["shift_id"] for s in calls}


def test_an_edit_while_running_is_served(data_dir: Path):
    api, _ = api_for(data_dir)
    bearer = token(api)[1]["access_token"]
    path = data_dir / STORE / "shifts.json"
    doc = json.loads(path.read_text())
    doc["shifts"][0].update(status="cancelled", updated_at="2026-11-23T15:00:00Z")
    path.write_text(json.dumps(doc))
    items = every_page(api, bearer, updated_since="2026-11-23T14:59:00Z")
    assert [(s["shift_id"], s["status"]) for s in items] == [(doc["shifts"][0]["shift_id"], "cancelled")]


def test_over_the_rate_limit_gets_429_with_retry_after(data_dir: Path):
    api, clock = api_for(data_dir, rate_limit=2)
    bearer = token(api)[1]["access_token"]  # uses one of the two calls this second
    assert get(api, bearer)[0] == 200
    status, headers, _ = get(api, bearer)
    assert (status, headers["Retry-After"]) == (429, "1")
    clock.now += 1
    assert get(api, bearer)[0] == 200


def test_fail_every_n_answers_503(data_dir: Path):
    api, _ = api_for(data_dir, fail_every=3)
    bearer = token(api)[1]["access_token"]
    assert [get(api, bearer)[0] for _ in range(5)] == [200, 503, 200, 200, 503]


@pytest.mark.parametrize("query", [
    {"limit": "0"}, {"limit": "101"}, {"limit": "ten"}, {"cursor": "not-base64!"},
    {"cursor": "WzEsMl0="},  # [1, 2]: valid base64 and JSON, wrong shape
    {"updated_since": "2026-11-23T10:00:00"},  # no time zone
])
def test_bad_query_parameters_get_400(data_dir: Path, query: dict):
    api, _ = api_for(data_dir)
    assert get(api, token(api)[1]["access_token"], **query)[0] == 400


def test_an_unknown_store_or_a_path_trick_gets_404(data_dir: Path):
    api, _ = api_for(data_dir)
    headers = {"Authorization": f"Bearer {token(api)[1]['access_token']}"}
    for store in ("STORE-999", "..", "%2e%2e"):
        assert api.handle("GET", f"/v1/stores/{store}/shifts", {}, headers, b"")[0] == 404


def test_over_http(data_dir: Path):
    api, _ = api_for(data_dir, page_size=100)
    server = serve(api, "127.0.0.1", 0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        form = f"grant_type=client_credentials&client_id={CLIENT}&client_secret={SECRET}".encode()
        with urllib.request.urlopen(urllib.request.Request(f"{base}/oauth/token", data=form)) as r:
            bearer = json.load(r)["access_token"]
        request = urllib.request.Request(f"{base}/v1/stores/{STORE}/shifts", headers={"Authorization": f"Bearer {bearer}"})
        with urllib.request.urlopen(request) as r:
            assert len(json.load(r)["data"]) == len(shifts_for(1))
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(f"{base}/v1/stores/{STORE}/shifts")
        assert e.value.code == 401
    finally:
        server.shutdown()
        server.server_close()
    assert api.served == Counter({200: 2, 401: 1})
