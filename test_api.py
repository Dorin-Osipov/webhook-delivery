import http.client
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier, Thread
from wsgiref.simple_server import make_server

from api import application
from delivery import Worker
from demo import receiver


class ProducerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "queue.db")
        self.url, self.received = self.enterContext(receiver([503, 204]))
        server = self.enterContext(make_server("127.0.0.1", 0, application(self.path, self.url)))
        self.port = server.server_port
        thread = Thread(target=server.serve_forever)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)

    def request(self, method, path, body=None, key="approval"):
        headers = {"Content-Type": "application/json"}
        if key:
            headers["Idempotency-Key"] = key
        with closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            return response.status, json.load(response)

    def test_http_submission_retry_and_history(self):
        status, receipt = self.request("POST", "/events", '{"a":1,"b":2}')
        self.assertEqual(status, 201)
        self.assertEqual(self.request("POST", "/events", '{"b":2,"a":1}'), (200, receipt))
        self.assertEqual(self.request("POST", "/events", '{"a":2}')[0], 409)
        path = "/events/" + receipt["id"]
        self.assertEqual(self.request("GET", path), (200, dict(receipt, state="pending", attempts=[])))
        with closing(sqlite3.connect(self.path)) as db:
            worker = Worker(db, self.url)
            worker.run_one()
            worker.run_one(now=time.time() + 5)
        status, event = self.request("GET", path)
        self.assertEqual((status, event["state"]), (200, "delivered"))
        self.assertEqual([a["status"] for a in event["attempts"]], [503, 204])
        self.assertEqual(self.request("POST", "/events", '{"a":1,"b":2}'), (200, receipt))
        self.assertEqual(self.request("GET", "/events/unknown")[0], 404)

    def test_invalid_requests(self):
        for body, key, status in [("{}", None, 400), ("[]", "k", 400), ("{", "k", 400),
                                  ('{"n":NaN}', "k", 400), (" " * 65537, "k", 413)]:
            with self.subTest(status=status):
                self.assertEqual(self.request("POST", "/events", body, key)[0], status)

    def test_concurrent_producers(self):
        barrier = Barrier(4)

        def submit(_):
            with closing(sqlite3.connect(self.path)) as db:
                worker = Worker(db, self.url)
                barrier.wait(timeout=5)
                return worker.submit("approval", {"supplier": "S-104"})

        with ThreadPoolExecutor(max_workers=4) as pool:
            receipts = list(pool.map(submit, range(4)))
        self.assertEqual(len({event for event, _ in receipts}), 1)
        self.assertEqual(sum(created for _, created in receipts), 1)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 1)

    def test_operator_replay_and_http_metrics(self):
        _, receipt = self.request("POST", "/events", "{}")
        event = receipt["id"]
        with receiver([400, 204]) as (url, received), closing(sqlite3.connect(self.path)) as db:
            worker = Worker(db, url)
            worker.run_one()
            cli = [sys.executable, str(Path(__file__).with_name("api.py"))]
            result = subprocess.check_output([*cli, "failures", "--db", self.path])
            failure, = json.loads(result)
            self.assertEqual((failure["id"], failure["status"], failure["attempt"]), (event, 400, 1))
            replay = [*cli, "replay", "--db", self.path, "--event", event, "--after-attempt", "1"]
            subprocess.run(replay, check=True, capture_output=True)
            self.assertEqual(subprocess.run(replay, capture_output=True).returncode, 1)
            worker.run_one()
            self.assertEqual(received, [(event, {}), (event, {})])
        self.assertEqual(self.request("GET", "/metrics"),
                         (200, dict(pending=0, delivered=1, failed=0, attempts=2, replays=1)))
