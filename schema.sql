BEGIN;
CREATE TABLE IF NOT EXISTS events (
    id text PRIMARY KEY,
    producer_key text NOT NULL UNIQUE,
    payload text NOT NULL,
    state text NOT NULL DEFAULT 'pending',
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_token text,
    completed_attempts integer NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS events_available ON events (available_at, id)
    WHERE state = 'pending';
CREATE TABLE IF NOT EXISTS attempts (
    event text NOT NULL REFERENCES events(id),
    number integer NOT NULL,
    started double precision NOT NULL,
    status integer,
    error text,
    PRIMARY KEY (event, number)
);
CREATE TABLE IF NOT EXISTS replays (
    event TEXT NOT NULL REFERENCES events(id),
    after_attempt INTEGER NOT NULL,
    PRIMARY KEY (event, after_attempt)
);
COMMIT;
