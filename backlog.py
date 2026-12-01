"""Reproduce a twelve-event backlog and its recovery using real loopback HTTP."""
import json
import sqlite3
import time
from contextlib import closing

from delivery import Worker
from demo import receiver
from operations import failures, metrics


def main():
    with receiver([400] * 3 + [204] * 9 + [503, 204, 204, 204]) as (url, received):
        with closing(sqlite3.connect(":memory:")) as db:
            worker = Worker(db, url)
            for number in range(12):
                worker.enqueue({"sequence": number})

            def snapshot(label, expected):
                measured = metrics(db)
                print(label, json.dumps(measured))
                if measured != dict(zip(("pending", "delivered", "failed", "attempts", "replays"), expected)):
                    raise RuntimeError(f"Unexpected queue metrics at {label}")

            snapshot("Queued", (12, 0, 0, 0, 0))
            while worker.run_one():
                pass
            snapshot("Initial drain", (0, 9, 3, 12, 0))
            for failure in failures(db):
                if not worker.replay(failure["id"], failure["attempt"]):
                    raise RuntimeError("Replay was rejected")
            snapshot("Requeued", (3, 9, 0, 12, 3))
            for tick in range(5):
                while worker.run_one(now=time.time() + tick):
                    pass
            snapshot("Recovered", (0, 12, 0, 16, 3))
            if len(received) != 16 or len({event for event, _ in received}) != 12:
                raise RuntimeError("Unexpected receiver history")


if __name__ == "__main__":
    main()
