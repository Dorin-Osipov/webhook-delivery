"""A PostgreSQL queue for workers sharing a destination and database."""
import json
from urllib.parse import urlsplit
from uuid import uuid4

from delivery import KeyConflict, next_state, send


class PostgresWorker:
    def __init__(self, db, destination, *, signing_key=None):
        self.signing_key = signing_key
        self.db = db
        self.destination = urlsplit(destination)
        if self.destination.scheme not in {"http", "https"} or not self.destination.hostname:
            raise ValueError("Expected an HTTP(S) receiver URL")

    def submit(self, key, payload):
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
        with self.db.transaction():
            created = self.db.execute("""
                INSERT INTO events(id, producer_key, payload) VALUES (%s, %s, %s)
                ON CONFLICT (producer_key) DO NOTHING RETURNING id
            """, (str(uuid4()), key, encoded)).fetchone()
            if created:
                return created["id"], True
            existing = self.db.execute(
                "SELECT id, payload FROM events WHERE producer_key=%s", (key,)
            ).fetchone()
            if existing["payload"] != encoded:
                raise KeyConflict("Idempotency key already used for a different payload")
            return existing["id"], False

    def inspect(self, event_id):
        rows = self.db.execute("""
            SELECT e.state, a.number, a.started, a.status, a.error
            FROM events e LEFT JOIN attempts a ON e.id=a.event
            WHERE e.id=%s ORDER BY a.number
        """, (event_id,)).fetchall()
        if rows:
            return {"id": event_id, "state": rows[0]["state"], "attempts": [
                {k: row[k] for k in ("number", "started", "status", "error")}
                for row in rows if row["number"] is not None
            ]}
        return None

    def replay(self, event_id, after_attempt):
        with self.db.transaction():
            updated = self.db.execute("""
                UPDATE events SET state='pending', available_at=clock_timestamp()
                WHERE id=%s AND state='failed' AND completed_attempts=%s
                RETURNING id
            """, (event_id, after_attempt))
            if updated.fetchone() is None:
                return False
            self.db.execute("INSERT INTO replays VALUES (%s,%s)", (event_id, after_attempt))
        return True

    def claim(self):
        # Autocommit releases the row lock before the outbound HTTP request.
        return self.db.execute("""
            WITH candidate AS (
                SELECT id FROM events
                WHERE state='pending' AND available_at <= statement_timestamp()
                ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE events e SET lease_token=%s,
                available_at=clock_timestamp() + interval '30 seconds'
            FROM candidate c WHERE e.id=c.id
            RETURNING e.id, e.payload, e.lease_token, e.completed_attempts,
                      (SELECT COALESCE(MAX(after_attempt),0) FROM replays WHERE event=e.id) AS baseline,
                      extract(epoch FROM clock_timestamp())::double precision AS started
        """, (str(uuid4()),)).fetchone()

    def finish(self, event, status, error):
        number = event["completed_attempts"] + 1
        cycle_attempt = number - event["baseline"]
        state = next_state(status, cycle_attempt)
        with self.db.transaction():
            updated = self.db.execute("""
                UPDATE events SET state=%s, completed_attempts=%s, lease_token=NULL,
                    available_at=clock_timestamp() + %s * interval '1 second'
                WHERE id=%s AND lease_token=%s
                RETURNING id
            """, (state, number, 2 ** (cycle_attempt - 1), event["id"], event["lease_token"]))
            if updated.fetchone() is None:
                return False
            self.db.execute("""
                INSERT INTO attempts(event, number, started, status, error)
                VALUES (%s,%s,%s,%s,%s)
            """, (event["id"], number, event["started"], status, error))
        return True

    def run_one(self):
        event = self.claim()
        if event is None:
            return None
        status, error = send(self.destination, event, self.signing_key)
        self.finish(event, status, error)
        return event["id"]
