import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
import unittest
from uuid import uuid4

from delivery import KeyConflict
from demo import receiver


@unittest.skipUnless(os.environ.get("TEST_POSTGRES_DSN"), "requires TEST_POSTGRES_DSN")
class PostgresTests(unittest.TestCase):
    def setUp(self):
        import psycopg
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
        from psycopg import sql

        dsn = os.environ["TEST_POSTGRES_DSN"]
        admin = self.enterContext(psycopg.connect(dsn, autocommit=True))
        schema = "queue_test_" + uuid4().hex
        name = sql.Identifier(schema)
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(name))
        self.addCleanup(admin.execute, sql.SQL("DROP SCHEMA {} CASCADE").format(name))
        admin.execute(sql.SQL("SET search_path TO {}").format(name))
        admin.execute(Path(__file__).with_name("schema.sql").read_text())
        self.dsn = make_conninfo(**(conninfo_to_dict(dsn) | {"options": "-c search_path=" + schema}))
        self.url, self.received = self.enterContext(receiver([204]))
        # libpq key/value syntax is used here to scope each test to its own schema.
        from pgqueue import PostgresWorker
        from psycopg.rows import dict_row
        self.connect = lambda: psycopg.connect(self.dsn, autocommit=True, row_factory=dict_row)
        self.worker = PostgresWorker(self.enterContext(self.connect()), self.url)

    def test_competing_workers(self):
        from pgqueue import PostgresWorker
        event, _ = self.worker.submit("approval", {"id": 10})
        barrier = Barrier(4)
        def run(_):
            with self.connect() as db:
                worker = PostgresWorker(db, self.url)
                barrier.wait(timeout=10)
                return worker.run_one()
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(run, range(4)))
        self.assertCountEqual(results, [event, None, None, None])
        self.assertEqual(self.received, [(event, {"id": 10})])
        self.assertEqual(self.worker.inspect(event)["state"], "delivered")
        self.assertEqual(self.worker.submit("approval", {"id": 10}), (event, False))
        with self.assertRaises(KeyConflict):
            self.worker.submit("approval", {"id": 11})

    def test_recovery_fences_late_completion(self):
        from pgqueue import PostgresWorker
        event, _ = self.worker.submit("restart", {})
        with self.connect() as db:
            lost = PostgresWorker(db, self.url).claim()
        self.assertIsNone(self.worker.claim())
        self.worker.db.execute("UPDATE events SET available_at=now() WHERE id=%s", (event,))
        replacement = self.worker.claim()
        self.assertEqual(replacement["id"], lost["id"])
        self.assertNotEqual(replacement["lease_token"], lost["lease_token"])
        self.assertFalse(self.worker.finish(lost, 204, None))
        self.assertEqual(self.worker.inspect(event)["attempts"], [])
        self.assertTrue(self.worker.finish(replacement, 503, None))
        self.assertIsNone(self.worker.claim())
        self.worker.db.execute("UPDATE events SET available_at=now() WHERE id=%s", (event,))
        self.assertEqual(self.worker.run_one(), event)
        result = self.worker.inspect(event)
        self.assertEqual(result["state"], "delivered")
        self.assertEqual([a["status"] for a in result["attempts"]], [503, 204])

    def test_replay_is_guarded_and_resets_retry_budget(self):
        from operations import failures, metrics
        event, _ = self.worker.submit("failed", {})
        def finish(status):
            self.worker.db.execute("UPDATE events SET available_at=now() WHERE id=%s", (event,))
            self.assertTrue(self.worker.finish(self.worker.claim(), status, None))

        for _ in range(3):
            finish(503)
        self.assertEqual(failures(self.worker.db)[0]["attempt"], 3)
        self.assertFalse(self.worker.replay(event, 2))
        self.assertTrue(self.worker.replay(event, 3))
        self.assertFalse(self.worker.replay(event, 3))
        finish(503)
        finish(204)
        self.assertEqual(metrics(self.worker.db), dict(pending=0, delivered=1, failed=0,
                                                      attempts=5, replays=1))
        self.assertEqual([a["number"] for a in self.worker.inspect(event)["attempts"]], list(range(1, 6)))
