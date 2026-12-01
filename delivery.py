"""Deliver an event to a configured receiver and record each HTTP attempt."""
import http.client
import json
import sqlite3
import time
from urllib.parse import urlsplit
from uuid import uuid4

from signing import signature


class KeyConflict(ValueError):
    """An idempotency key already identifies a different event payload."""


def send(url, event, signing_key=None):
    transport = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    connection = transport(url.hostname, url.port, timeout=3)
    status = error = None
    try:
        path = (url.path or "/") + ("?" + url.query if url.query else "")
        body = event["payload"].encode("utf-8")
        headers = {"Content-Type": "application/json", "Webhook-Id": event["id"]}
        if signing_key is not None:
            timestamp = str(int(time.time()))
            headers["Webhook-Timestamp"] = timestamp
            headers["Webhook-Signature"] = signature(signing_key, event["id"], timestamp, body)
        connection.request("POST", path, body=body, headers=headers)
        status = connection.getresponse().status
    except (OSError, http.client.HTTPException) as exc:
        error = type(exc).__name__
    finally:
        connection.close()
    return status, error


def next_state(status, number):
    retryable = status is None or status in (408, 429) or 500 <= status < 600
    state = "failed"
    if status is not None and 200 <= status < 300:
        state = "delivered"
    elif retryable and number < 3:
        state = "pending"
    return state


class Worker:
    """Single-worker SQLite queue. A receiver can deduplicate by Webhook-Id."""

    def __init__(self, db, destination, *, signing_key=None):
        self.signing_key = signing_key
        self.db = db
        self.destination = urlsplit(destination)
        if self.destination.scheme not in {"http", "https"} or not self.destination.hostname:
            raise ValueError("Expected an HTTP(S) receiver URL")
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY, payload TEXT NOT NULL, due REAL NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending'
            );
            CREATE TABLE IF NOT EXISTS submissions (
                key TEXT PRIMARY KEY, event TEXT NOT NULL UNIQUE REFERENCES events(id)
            );
            CREATE TABLE IF NOT EXISTS attempts (
                event TEXT NOT NULL REFERENCES events(id), number INTEGER NOT NULL,
                started REAL NOT NULL, status INTEGER, error TEXT,
                PRIMARY KEY (event, number)
            );
            CREATE TABLE IF NOT EXISTS replays (
                event TEXT NOT NULL REFERENCES events(id),
                after_attempt INTEGER NOT NULL,
                PRIMARY KEY (event, after_attempt)
            );
        """)

    def enqueue(self, payload):
        event_id = str(uuid4())
        with self.db:
            self.db.execute("INSERT INTO events(id,payload,due) VALUES (?,?,?)",
                            (event_id, json.dumps(payload), time.time()))
        return event_id

    def submit(self, key, payload):
        """Reserve a producer key and enqueue its event in the same transaction."""
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            existing = self.db.execute(
                "SELECT id, payload FROM submissions JOIN events ON events.id=submissions.event "
                "WHERE submissions.key=?", (key,)
            ).fetchone()
            if existing:
                if existing["payload"] != encoded:
                    raise KeyConflict("Idempotency key already used for a different payload")
                return existing["id"], False
            event_id = str(uuid4())
            self.db.execute("INSERT INTO events(id,payload,due) VALUES (?,?,?)",
                            (event_id, encoded, time.time()))
            self.db.execute("INSERT INTO submissions(key,event) VALUES (?,?)", (key, event_id))
            return event_id, True

    def inspect(self, event_id):
        """Read the event state and attempt history from one SQLite snapshot."""
        with self.db:
            self.db.execute("BEGIN")
            row = self.db.execute("SELECT state FROM events WHERE id=?", (event_id,)).fetchone()
            if row is None:
                return None
            return {"id": event_id, "state": row["state"], "attempts": self.history(event_id)}

    def replay(self, event_id, after_attempt):
        with self.db:
            updated = self.db.execute("""
                UPDATE events SET state='pending', due=?
                WHERE id=? AND state='failed'
                  AND (SELECT MAX(number) FROM attempts WHERE event=events.id)=?
            """, (time.time(), event_id, after_attempt))
            if updated.rowcount != 1:
                return False
            self.db.execute("INSERT INTO replays VALUES (?,?)", (event_id, after_attempt))
        return True

    def history(self, event_id):
        return [dict(row) for row in self.db.execute(
            "SELECT number, started, status, error FROM attempts WHERE event=? ORDER BY number",
            (event_id,))]

    def run_one(self, *, now=None):
        """Process one due event. Return its ID, or None when the queue is idle."""
        now = time.time() if now is None else now
        event = self.db.execute(
            "SELECT * FROM events WHERE state='pending' AND due<=? ORDER BY due,id LIMIT 1",
            (now,)).fetchone()
        if event is None:
            return None
        status, error = send(self.destination, event, self.signing_key)
        number = len(self.history(event["id"])) + 1
        baseline = self.db.execute("SELECT COALESCE(MAX(after_attempt),0) FROM replays WHERE event=?",
                                   (event["id"],)).fetchone()[0]
        cycle_attempt = number - baseline
        state = next_state(status, cycle_attempt)
        with self.db:
            self.db.execute("INSERT INTO attempts VALUES (?,?,?,?,?)",
                            (event["id"], number, now, status, error))
            self.db.execute("UPDATE events SET state=?, due=? WHERE id=?",
                            (state, max(time.time(), now) + 2 ** (cycle_attempt - 1), event["id"]))
        return event["id"]
