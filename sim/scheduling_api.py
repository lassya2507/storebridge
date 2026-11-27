"""A stand-in for a store's scheduling (workforce-management) system: a small REST API.

Run (from the repo root):
    SCHEDULING_CLIENT_ID=edge-agent SCHEDULING_CLIENT_SECRET=<16+ characters> \\
        python -m sim.scheduling_api --data data/out/systems/2026-11-23 --port 8081

It behaves like the vendor APIs a connector meets in the field, faults included:

    POST /oauth/token                 client credentials -> a bearer token that expires
    GET  /v1/stores/<store>/shifts    ?updated_since=<ISO time>&cursor=<opaque>&limit=<1-100>

Shifts come sorted by (updated_at, shift_id) and are paged with a keyset cursor, so a shift edited
while a client pages through moves to the end instead of shifting every page after it. A missing or
expired token gets 401; more than --rate-limit calls a second get 429 with Retry-After; with
--fail-every N, every Nth call gets 503. The backing file is re-read when it changes, so a shift
can be edited while the API runs. Standard library only. Simulated data.
"""

from __future__ import annotations

import argparse
import base64
import hmac
import json
import math
import os
import re
import secrets
import signal
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable
from urllib.parse import parse_qs, urlsplit

MAX_BODY_BYTES = 4096
MAX_LIMIT = 100
STORE_ID = re.compile(r"[A-Za-z0-9-]{1,32}")  # also keeps "../" out of the file path

Response = tuple[int, dict[str, str], dict]


def error(status: int, code: str, description: str, **headers: str) -> Response:
    return status, headers, {"error": code, "error_description": description}


class SchedulingApi:
    """The API's behaviour, apart from HTTP, so tests can call it directly and move its clock."""

    def __init__(self, data_dir: Path, client_id: str, client_secret: str, *, token_ttl: int = 300,
                 rate_limit: float = 0, fail_every: int = 0, page_size: int = 25,
                 clock: Callable[[], float] = time.monotonic):
        if len(client_secret) < 16:
            raise ValueError("the client secret must be at least 16 characters; there is no default")
        self._data_dir = data_dir
        self._client_id, self._client_secret = client_id.encode(), client_secret.encode()
        self._token_ttl, self._rate, self._fail_every = token_ttl, rate_limit, fail_every
        self._page_size, self._clock = page_size, clock
        self._tokens: dict[str, float] = {}  # token -> when it expires, on self._clock
        self._bucket, self._bucket_at = max(rate_limit, 1.0), clock()
        self._calls = 0
        self._cache: dict[str, tuple[int, list[dict]]] = {}
        self._lock = threading.Lock()
        self.served = Counter()  # status codes answered, for tests and tools/run_agent.py

    def handle(self, method: str, path: str, query: dict[str, list[str]], headers, body: bytes) -> Response:
        status, out_headers, payload = self._route(method, path, query, headers, body)
        with self._lock:
            self.served[status] += 1
        return status, out_headers, payload

    def _route(self, method, path, query, headers, body) -> Response:
        with self._lock:
            self._calls += 1
            if self._fail_every and self._calls % self._fail_every == 0:
                return error(503, "unavailable", "the scheduling service is briefly unavailable")
            if self._rate and not self._take_from_bucket():
                wait = math.ceil((1 - self._bucket) / self._rate)
                return error(429, "rate_limited", "too many requests", **{"Retry-After": str(max(wait, 1))})

        if method == "POST" and path == "/oauth/token":
            return self._token(body)
        store = re.fullmatch(r"/v1/stores/([^/]+)/shifts", path)
        if method == "GET" and store:
            return self._shifts(store.group(1), query, headers.get("Authorization") or "")
        return error(404, "not_found", "no such endpoint")

    def _take_from_bucket(self) -> bool:
        """A token bucket: refills at the rate limit, holds at most one second's worth."""
        now = self._clock()
        self._bucket = min(max(self._rate, 1.0), self._bucket + (now - self._bucket_at) * self._rate)
        self._bucket_at = now
        if self._bucket < 1:
            return False
        self._bucket -= 1
        return True

    def _token(self, body: bytes) -> Response:
        form = parse_qs(body.decode("utf-8", "replace"))
        if form.get("grant_type") != ["client_credentials"]:
            return error(400, "unsupported_grant_type", "only client_credentials is supported")
        given_id = form.get("client_id", [""])[0].encode()
        given_secret = form.get("client_secret", [""])[0].encode()
        # Constant-time comparisons, both always made, so timing says nothing about which was wrong.
        ok = hmac.compare_digest(given_id, self._client_id) & hmac.compare_digest(given_secret, self._client_secret)
        if not ok:
            return error(401, "invalid_client", "unknown client or wrong secret")
        token = secrets.token_urlsafe(32)
        with self._lock:
            now = self._clock()
            self._tokens = {t: exp for t, exp in self._tokens.items() if exp > now}
            self._tokens[token] = now + self._token_ttl
        return 200, {"Cache-Control": "no-store"}, {
            "access_token": token, "token_type": "Bearer", "expires_in": self._token_ttl}

    def _shifts(self, store_id: str, query: dict[str, list[str]], authorization: str) -> Response:
        challenge = {"WWW-Authenticate": 'Bearer error="invalid_token"'}
        if not authorization.startswith("Bearer "):
            return error(401, "invalid_token", "a bearer token is required", **{"WWW-Authenticate": "Bearer"})
        with self._lock:
            expires = self._tokens.get(authorization.removeprefix("Bearer "))
        if expires is None:
            return error(401, "invalid_token", "unknown token", **challenge)
        if expires <= self._clock():
            return error(401, "invalid_token", "the access token expired", **challenge)

        shifts = self._load(store_id) if STORE_ID.fullmatch(store_id) else None
        if shifts is None:
            return error(404, "not_found", "no such store")
        try:
            limit = int(query.get("limit", [self._page_size])[0])
            since = query.get("updated_since", [None])[0]
            since = None if since is None else utc_text(datetime.fromisoformat(since))
            cursor = query.get("cursor", [None])[0]
            after = None if cursor is None else tuple(json.loads(base64.urlsafe_b64decode(cursor)))
            if after is not None and (len(after) != 2 or not all(isinstance(v, str) for v in after)):
                raise ValueError("cursor")
        except (ValueError, TypeError) as e:
            return error(400, "invalid_request", f"bad query parameter: {type(e).__name__}")
        if not 1 <= limit <= MAX_LIMIT:
            return error(400, "invalid_request", f"limit must be 1 to {MAX_LIMIT}")

        matching = [s for s in shifts
                    if (since is None or s["updated_at"] >= since)
                    and (after is None or (s["updated_at"], s["shift_id"]) > after)]
        page = matching[:limit]
        more = len(matching) > limit
        next_cursor = base64.urlsafe_b64encode(
            json.dumps([page[-1]["updated_at"], page[-1]["shift_id"]]).encode()).decode() if more else None
        return 200, {}, {"data": page, "next_cursor": next_cursor}

    def _load(self, store_id: str) -> list[dict] | None:
        path = self._data_dir / store_id / "shifts.json"
        try:
            changed = path.stat().st_mtime_ns
        except FileNotFoundError:
            return None
        with self._lock:
            cached = self._cache.get(store_id)
            if cached is None or cached[0] != changed:
                shifts = json.loads(path.read_text(encoding="utf-8"))["shifts"]
                cached = (changed, sorted(shifts, key=lambda s: (s["updated_at"], s["shift_id"])))
                self._cache[store_id] = cached
            return cached[1]


def utc_text(moment: datetime) -> str:
    """The API's time format. A time without a zone is refused rather than guessed."""
    if moment.tzinfo is None:
        raise ValueError("updated_since needs a time zone")
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Handler(BaseHTTPRequestHandler):
    server_version = "SimScheduling/1"

    def do_GET(self):
        self._serve("GET")

    def do_POST(self):
        self._serve("POST")

    def _serve(self, method: str) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY_BYTES:
            status, headers, payload = error(413, "too_large", "request body too large")
        else:
            body = self.rfile.read(length) if length else b""
            url = urlsplit(self.path)
            status, headers, payload = self.server.api.handle(
                method, url.path, parse_qs(url.query), self.headers, body)
        data = json.dumps(payload).encode()
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format, *args):
        # Method, path and status only: never headers (they carry tokens) or bodies (secrets, staff).
        code = args[1] if len(args) > 1 else "-"
        sys.stderr.write(f"{self.log_date_time_string()} {self.command} {urlsplit(self.path).path} {code}\n")


def serve(api: SchedulingApi, host: str, port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), Handler)
    server.api = api
    return server


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Simulated scheduling API (standard library only).")
    p.add_argument("--data", type=Path, required=True, help="A systems/<date> folder from sim.run.")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8081)
    p.add_argument("--token-ttl", type=int, default=300, help="Seconds a token lasts.")
    p.add_argument("--rate-limit", type=float, default=0, help="Calls per second before 429 (0 = off).")
    p.add_argument("--fail-every", type=int, default=0, help="Answer every Nth call with 503 (0 = off).")
    p.add_argument("--page-size", type=int, default=25)
    args = p.parse_args(argv)

    client_id = os.environ.get("SCHEDULING_CLIENT_ID")
    client_secret = os.environ.get("SCHEDULING_CLIENT_SECRET")
    if not client_id or not client_secret:
        sys.exit("set SCHEDULING_CLIENT_ID and SCHEDULING_CLIENT_SECRET; there are no default credentials")
    api = SchedulingApi(args.data, client_id, client_secret, token_ttl=args.token_ttl,
                        rate_limit=args.rate_limit, fail_every=args.fail_every, page_size=args.page_size)
    server = serve(api, args.host, args.port)
    # `docker stop` sends SIGTERM: stop serving and exit 0 instead of being killed.
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    print(f"scheduling API on {args.host}:{server.server_port}, data {args.data}", flush=True)
    server.serve_forever()
    server.server_close()
    print(f"served: {dict(sorted(api.served.items()))}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
