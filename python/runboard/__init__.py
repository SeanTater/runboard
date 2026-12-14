"""runboard — tiny reporting client for Runboard.

Zero dependencies (stdlib only), fire-and-forget: a dashboard outage never
breaks the job it instruments. Jobs stay standalone; this is sugar, not a
framework — deleting every runboard call leaves your script working exactly
the same.

    pip install runboard-client

    from runboard import track

    @track(project="backtests", slug="q3-momentum", total=5000)
    def backtest():
        for epoch in range(5000):
            ...
            board.update(done=epoch)   # module-level singleton

Contract reference: GET http://127.0.0.1:7878/skill.md
"""

from __future__ import annotations

import functools
import json
import os
import queue
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

__version__ = "0.1.0"
__all__ = ["RunBoard", "Run", "track", "tqdm_callback", "board"]

DEFAULT_URL = "http://127.0.0.1:7878"


def _base_url() -> str:
    return os.environ.get("RUNBOARD_URL", DEFAULT_URL)


class Run:
    """A registered run. All methods are safe to call from anywhere and
    never raise: reporting failures are swallowed (logged in debug mode)."""

    def __init__(self, board: "RunBoard", project: str, slug: str, **fields: Any):
        self._board = board
        self.project = project
        self.slug = slug
        self.key = f"{project}/{slug}"
        self._finished = False
        board._enqueue({"op": "register", "key": self.key, "body": {"project": project, "slug": slug, **fields}})

    # -- progress ---------------------------------------------------------

    def update(self, done: Optional[int] = None, total: Optional[int] = None,
               message: Optional[str] = None, stall_after: Optional[int] = None) -> None:
        body: Dict[str, Any] = {}
        if done is not None:
            body["done"] = done
        if total is not None:
            body["total"] = total
        if message is not None:
            body["message"] = message
        if stall_after is not None:
            body["stall_after"] = stall_after
        if body:
            self._board._enqueue({"op": "patch", "key": self.key, "body": body})

    def log(self, message: str) -> None:
        self._board._enqueue({"op": "events", "key": self.key, "events": [{"kind": "log", "message": message}]})

    def metric(self, message: str, value: Optional[float] = None, data: Optional[dict] = None) -> None:
        event: Dict[str, Any] = {"kind": "metric", "message": message}
        if value is not None:
            event["value"] = value
        if data is not None:
            event["data"] = data
        self._board._enqueue({"op": "events", "key": self.key, "events": [event]})

    def error(self, message: str, data: Optional[dict] = None) -> None:
        event: Dict[str, Any] = {"kind": "error", "message": message}
        if data is not None:
            event["data"] = data
        self._board._enqueue({"op": "events", "key": self.key, "events": [event]})

    def artifact(self, message: str, path: Optional[str] = None, data: Optional[dict] = None) -> None:
        event: Dict[str, Any] = {"kind": "artifact", "message": message}
        payload = dict(data or {})
        if path is not None:
            payload["path"] = path
        event["data"] = payload
        self._board._enqueue({"op": "events", "key": self.key, "events": [event]})

    # -- lifecycle ----------------------------------------------------------

    def finish(self, status: str = "done", message: Optional[str] = None) -> None:
        """Flush everything for this run, then set the terminal status.
        Blocks briefly so the final state is guaranteed delivered (best effort)."""
        if self._finished:
            return
        self._finished = True
        evt = threading.Event()
        body: Dict[str, Any] = {"status": status}
        if message is not None:
            body["message"] = message
        self._board._enqueue({"op": "finish", "key": self.key, "body": body, "done": evt})
        evt.wait(timeout=10)

    def __enter__(self) -> "Run":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is not None:
            self.error(f"{exc_type.__name__}: {exc}",
                       data={"traceback": traceback.format_exc()[-4000:]})
            self.finish("failed")
        else:
            self.finish("done")
        return False  # never swallow exceptions


class RunBoard:
    """Client for one Runboard server. Spawns a daemon worker thread that
    drains a queue: registers in order, coalesces progress patches (latest
    wins), batches events (<=500 per call), and heartbeats silent runs so
    they are not marked stalled during long quiet phases."""

    def __init__(self, base_url: Optional[str] = None, *,
                 heartbeat_interval: float = 30.0,
                 request_timeout: float = 5.0,
                 debug: bool = False):
        self.base_url = (base_url or _base_url()).rstrip("/")
        self.heartbeat_interval = heartbeat_interval
        self.request_timeout = request_timeout
        self.debug = debug
        self._q: "queue.Queue[dict]" = queue.Queue()
        self._runs: Dict[str, Run] = {}
        self._lock = threading.Lock()
        self._closed = threading.Event()
        self._worker = threading.Thread(target=self._work, name="runboard-client", daemon=True)
        self._worker.start()

    # -- public API -----------------------------------------------------------

    def run(self, project: str, slug: str, *, name: Optional[str] = None,
            total: Optional[int] = None, message: Optional[str] = None,
            tags: Optional[List[str]] = None, metadata: Optional[dict] = None,
            stall_after: Optional[int] = None, notify: Optional[bool] = None) -> Run:
        """Register a run (idempotent upsert). Use as a context manager to
        auto-finish: `with board.run(...) as r: ...`."""
        fields: Dict[str, Any] = {}
        if name is not None:
            fields["name"] = name
        if total is not None:
            fields["total"] = total
        if message is not None:
            fields["message"] = message
        if tags is not None:
            fields["tags"] = tags
        if metadata is not None:
            fields["metadata"] = metadata
        if stall_after is not None:
            fields["stall_after"] = stall_after
        if notify is not None:
            fields["notify"] = notify
        with self._lock:
            r = Run(self, project, slug, **fields)
            self._runs[r.key] = r
        return r

    def close(self) -> None:
        self._closed.set()

    # -- internals -------------------------------------------------------------

    def _enqueue(self, op: dict) -> None:
        if not self._closed.is_set():
            self._q.put(op)

    def _request(self, method: str, path: str, body: Optional[dict] = None) -> Optional[int]:
        url = self.base_url + urllib.parse.quote(path)
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.request_timeout) as resp:
                return resp.status
        except Exception as e:  # fire-and-forget: never break the job
            if self.debug:
                print(f"[runboard] {method} {path} failed: {e}", file=sys.stderr)
            return None

    def _work(self) -> None:
        last_activity: Dict[str, float] = {}
        while not self._closed.is_set():
            try:
                op = self._q.get(timeout=1.0)
            except queue.Empty:
                op = None
            if op is not None:
                # drain everything currently queued so patches coalesce and
                # events batch within one flush cycle
                batch = [op]
                while True:
                    try:
                        batch.append(self._q.get_nowait())
                    except queue.Empty:
                        break
                self._process(batch, last_activity)
            # heartbeats for runs that have gone quiet
            now = time.time()
            with self._lock:
                quiet = [(k, now - last_activity.get(k, 0.0))
                         for k, r in self._runs.items() if not r._finished]
            for key, idle in quiet:
                if idle >= self.heartbeat_interval:
                    self._request("PATCH", f"/api/runs/{key}", {})
                    last_activity[key] = now

    def _process(self, ops: List[dict], last_activity: Dict[str, float]) -> None:
        """Process a batch: registers first (order matters), then coalesced
        patches (latest wins per run), then batched events, then finishes."""
        # a "finish" op forces a synchronous flush of everything before it
        finish_ops = [o for o in ops if o["op"] == "finish"]
        normal = [o for o in ops if o["op"] != "finish"]

        for op in normal:
            if op["op"] == "register":
                self._request("POST", "/api/runs", op["body"])
                last_activity[op["key"]] = time.time()

        merged: Dict[str, dict] = {}
        order: List[str] = []
        for op in normal:
            if op["op"] == "patch":
                if op["key"] not in merged:
                    order.append(op["key"])
                    merged[op["key"]] = {}
                merged[op["key"]].update(op["body"])
        for key in order:
            self._request("PATCH", f"/api/runs/{key}", merged[key])
            last_activity[key] = time.time()

        events: Dict[str, List[dict]] = {}
        for op in normal:
            if op["op"] == "events":
                events.setdefault(op["key"], []).extend(op["events"])
        for key, evs in events.items():
            for i in range(0, len(evs), 500):
                self._request("POST", f"/api/runs/{key}/events", {"events": evs[i:i + 500]})
            last_activity[key] = time.time()

        for op in finish_ops:
            self._request("PATCH", f"/api/runs/{op['key']}", op["body"])
            op["done"].set()


# module-level singleton + convenience ----------------------------------------

board = RunBoard()


def track(project: Optional[str] = None, slug: Optional[str] = None, *,
          client: Optional[RunBoard] = None, **fields: Any):
    """Decorator: register a run around the function's lifetime.

    Exceptions become an `error` event (with traceback) and status "failed";
    clean returns set status "done". The slug defaults to the function name
    plus a timestamp."""

    def deco(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            b = client or board
            s = slug or f"{fn.__name__}-{time.strftime('%Y%m%d-%H%M%S')}"
            p = project or "python"
            run_fields = dict(fields)
            run_fields.setdefault("name", fn.__qualname__)
            # Run.__exit__ handles the happy path (done) and exceptions
            # (error event with traceback + failed)
            with b.run(p, s, **run_fields):
                return fn(*args, **kwargs)

        return wrapper

    return deco


def tqdm_callback(run: Run, every: float = 1.0):
    """Bridge for tqdm: `tqdm(items, callback=tqdm_callback(run))`.
    Throttled to at most one update per `every` seconds."""
    last = [0.0]

    def cb(monkey, tqdm_obj):
        now = time.time()
        if now - last[0] >= every:
            last[0] = now
            run.update(done=getattr(tqdm_obj, "n", None),
                       total=getattr(tqdm_obj, "total", None))

    return cb