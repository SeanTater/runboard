"""Tests for the runboard client against a minimal fake Runboard server.

Run: python -m unittest discover -s python/tests -v   (from repo root)
"""

import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from runboard import RunBoard, track, tqdm_callback


class Recorder(BaseHTTPRequestHandler):
    """Captures every request; responds 200 {}."""

    requests = []  # (method, path, body-json)

    def _handle(self):
        length = int(self.headers.get("Content-Length", 0) or 0)
        raw = self.rfile.read(length) if length else b""
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = None
        type(self).requests.append((self.command, self.path, body))
        resp = b"{}"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)

    do_GET = do_POST = do_PATCH = do_DELETE = _handle

    def log_message(self, *args):  # silence
        pass


class ClientTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        Recorder.requests = []
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Recorder)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        Recorder.requests = []
        self.board = RunBoard(f"http://127.0.0.1:{self.port}",
                              heartbeat_interval=0.15, request_timeout=2)

    def tearDown(self):
        self.board.close()

    def wait_for(self, predicate, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.02)
        return False

    def patches(self, key):
        return [(m, p, b) for m, p, b in Recorder.requests
                if m == "PATCH" and p == f"/api/runs/{key}"]

    # -- tests -----------------------------------------------------------------

    def test_lifecycle(self):
        with self.board.run("proj", "job1", name="Job One", total=10) as r:
            r.update(done=5, message="halfway")
            r.log("something happened")
            r.metric("sharpe", 1.4)
        self.assertTrue(self.wait_for(lambda: any(
            m == "PATCH" and b and b.get("status") == "done"
            for m, p, b in Recorder.requests)))
        methods = [(m, p) for m, p, b in Recorder.requests]
        self.assertIn(("POST", "/api/runs"), methods)
        # register payload carries the fields
        reg = next(b for m, p, b in Recorder.requests if (m, p) == ("POST", "/api/runs"))
        self.assertEqual(reg["project"], "proj")
        self.assertEqual(reg["slug"], "job1")
        self.assertEqual(reg["total"], 10)
        # log + metric arrived as one batched events call
        ev = [b for m, p, b in Recorder.requests if p == "/api/runs/proj/job1/events"]
        self.assertTrue(ev)
        kinds = [e["kind"] for chunk in ev for e in chunk["events"]]
        self.assertEqual(kinds, ["log", "metric"])

    def test_progress_coalescing(self):
        r = self.board.run("p", "fast")
        for i in range(50):
            r.update(done=i)
        # wait for a flush cycle, then count PATCHes to this run
        time.sleep(0.4)
        n = len(self.patches("p/fast"))
        self.assertLess(n, 10, f"expected coalescing, got {n} PATCHes for 50 updates")

    def test_event_batching_chunks_at_500(self):
        r = self.board.run("p", "chatty")
        for i in range(1200):
            r.log(f"line {i}")
        self.assertTrue(self.wait_for(lambda: sum(
            len(b["events"]) for m, p, b in Recorder.requests
            if p == "/api/runs/p/chatty/events") >= 1200))
        chunks = [len(b["events"]) for m, p, b in Recorder.requests
                  if p == "/api/runs/p/chatty/events"]
        self.assertEqual(sum(chunks), 1200)
        self.assertIn(500, chunks)
        self.assertTrue(all(c <= 500 for c in chunks))

    def test_exception_marks_failed_with_traceback(self):
        with self.assertRaises(ValueError):
            with self.board.run("p", "boom") as r:
                r.log("about to fail")
                raise ValueError("kaboom")
        self.assertTrue(self.wait_for(lambda: any(
            m == "PATCH" and b and b.get("status") == "failed"
            for m, p, b in Recorder.requests)))
        ev = [e for m, p, b in Recorder.requests
              if p == "/api/runs/p/boom/events" for e in b["events"]]
        err = next(e for e in ev if e["kind"] == "error")
        self.assertIn("kaboom", err["message"])
        self.assertIn("ValueError", err["data"]["traceback"])

    def test_heartbeat_on_quiet_runs(self):
        self.board.run("p", "sleepy")
        # no updates: worker should send empty PATCH heartbeats
        self.assertTrue(self.wait_for(
            lambda: len([1 for m, p, b in self.patches("p/sleepy") if b == {}]) >= 2,
            timeout=3.0))

    def test_dead_dashboard_never_raises(self):
        dead = RunBoard("http://127.0.0.1:1", heartbeat_interval=0.1)
        try:
            with dead.run("p", "gone") as r:
                r.update(done=1)
                r.log("hello")
                r.finish("done")
        finally:
            dead.close()

    def test_track_decorator(self):
        @track(project="p", slug="decorated", client=self.board, total=3)
        def job():
            return 42

        self.assertEqual(job(), 42)
        self.assertTrue(self.wait_for(lambda: any(
            m == "PATCH" and b and b.get("status") == "done"
            for m, p, b in Recorder.requests if p == "/api/runs/p/decorated")))

    def test_tqdm_callback(self):
        class FakeTqdm:
            n = 7
            total = 10

        r = self.board.run("p", "tq")
        cb = tqdm_callback(r, every=0.0)
        cb(None, FakeTqdm())
        self.assertTrue(self.wait_for(lambda: any(
            m == "PATCH" and b and b.get("done") == 7 and b.get("total") == 10
            for m, p, b in self.patches("p/tq"))))


if __name__ == "__main__":
    unittest.main()