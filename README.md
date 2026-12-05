# Webhook Delivery Worker

What happens when a supplier is approved but the partner system is offline? This Python worker stores the notification in SQLite or PostgreSQL, retries transient failures, and records each attempt under a stable event ID.

## Docker Compose quickstart

From the repository root, run:

```sh
docker compose up --build --wait
docker compose exec -T api python walkthrough.py
```

The stack starts the producer API, PostgreSQL 16, a delivery worker and a test receiver. The walkthrough submits one event twice using the same producer key. For that event the receiver verifies each signature and returns three HTTP 503 responses. The script inspects the failed event, replays it through the operator CLI and checks that attempt four succeeded with HTTP 204 under the original event ID.

Each run creates a fresh event. Inspect its history at `http://127.0.0.1:8000/events/EVENT_ID` or view totals at `http://127.0.0.1:8000/metrics`. Totals include previous runs. Only the API port is published, on localhost. The database credentials and signing key bundled with Compose are for this local demo.

Stop the stack with `docker compose down`. Its named volume retains the queue and attempt history.

## Try a failed delivery

With Python 3.11+ run:

```sh
python demo.py
python -m unittest -v
```

The demo starts a loopback HTTP receiver. Its first response is 503. About a second later it accepts the same event with 204. Both lines show the same event ID. The demo uses a temporary database and cleans up after itself.

## Submit and inspect an event

Run these commands in separate terminals from the same directory. Point both at the same SQLite file and use your receiver's URL. The API listens on localhost and assumes one trusted producer namespace. Run one worker per SQLite database.

```sh
python api.py serve --db queue.db --destination http://127.0.0.1:9000/events
python api.py work --db queue.db --destination http://127.0.0.1:9000/events
```

Submit a notification twice with the same command:

```sh
curl -i http://127.0.0.1:8000/events -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: approval-S-104' -d '{"type":"supplier.approved","supplier_id":"S-104"}'
```

The first response is HTTP 201 and includes a `Location` header. A retry with the same JSON object returns HTTP 200 and the original ID, even after delivery. Changing the payload under the same key returns HTTP 409. Keys are retained for the lifetime of the database.

Fetch the returned location with `curl http://127.0.0.1:8000/events/EVENT_ID` (replace EVENT_ID). The response includes the current state and ordered attempts, with their start times, HTTP statuses and transport errors. An event waiting for its first attempt has an empty history.

## Run multiple workers with PostgreSQL

Use a separate PostgreSQL database for the shared queue. Set `WEBHOOK_DATABASE` to its connection URI in each terminal (for example, `postgresql://localhost/webhooks`). Install the driver and apply the schema once:

```sh
python -m pip install -r requirements-postgres.txt
psql "$WEBHOOK_DATABASE" -v ON_ERROR_STOP=1 -f schema.sql
```

Start the API with `python api.py serve --destination http://127.0.0.1:9000/events`. In two more terminals run `python api.py work --destination http://127.0.0.1:9000/events` against the same database. The submission and history endpoints work as above. Existing SQLite queues stay in their original files.

Workers claim due rows with `FOR UPDATE SKIP LOCKED` and commit a 30-second lease before calling the receiver. If a worker stops, another can reclaim the event once its lease expires. A new claim replaces the lease token, so a late result from the previous owner cannot change the event or its history. History records completed attempts. A crash after the receiver accepts a request can still cause a duplicate delivery with the same `Webhook-Id`.

## Signed deliveries

Run `python demo.py` to see a receiver verify both a failed delivery and its successful retry using a temporary shared key.

To enable signing on a worker, generate a key once and securely provision the same value to the receiver and every worker for that destination. For a local worker shell:

```sh
export WEBHOOK_SIGNING_SECRET="$(python -c 'import secrets, base64; print(base64.b64encode(secrets.token_bytes(32)).decode())')"
```

Each send includes `Webhook-Id`, `Webhook-Timestamp` (Unix seconds) and `Webhook-Signature`. The signature is `v1,` followed by base64-encoded HMAC-SHA256 over the ID, a dot, timestamp, another dot and the exact request body bytes. The worker timestamps each attempt and retains the event ID across retries. Unset the variable for legacy unsigned destinations. An empty or invalid configured key stops worker startup.

The [example receiver](demo.py) calls `verified(key, headers, raw_body)` before parsing JSON. Decode the configured secret with `decode_secret` and pass HTTP headers with case-insensitive lookup. Verification accepts timestamps within five minutes in either direction. A valid request can repeat during that window. Before applying a business action, receivers should record the event ID atomically with that action to handle duplicates.

## Delivery contract

- The operator configures one destination for the queue. Keep that destination stable across restarts. Producers supply JSON payloads.
- A 2xx response completes delivery. Network errors, HTTP 408, 429 and 5xx trigger up to two retries, after one and two seconds. Other responses end delivery immediately. Redirects are recorded as responses.
- The worker commits the attempt and the next queue state together. If the process stops after the receiver accepts a request but before that commit, the same event can arrive again. Receivers can use the stable `Webhook-Id` to deduplicate.
- Run one worker per SQLite database. The restart test reopens a file-backed database between attempts and verifies the receiver sees the same payload and ID.

## Inspect and replay a failed delivery

List the 50 most recent terminal failures in the operator CLI. Each entry includes the event ID, last attempt number, start time and HTTP status or transport error.

```sh
python api.py failures --db queue.db
python api.py replay --db queue.db --event EVENT_ID --after-attempt 3
```

Replace the ID and attempt number with the values you inspected. The command atomically requeues one event only if it is still failed at that attempt. Repeating a stale command exits with status 1. Replay preserves the payload, event ID and previous attempts and starts a fresh retry budget. The delivery worker uses its configured destination and signing key. With PostgreSQL, reapply `schema.sql` before upgrading, set `WEBHOOK_DATABASE` and omit `--db`.

## Measure backlog and recovery

`GET /metrics` returns one JSON snapshot of pending, delivered and failed event counts, completed attempts and accepted manual replays. Pending includes delayed retries and active PostgreSQL leases. Counts describe the events and history retained in this database.

Run `python backlog.py` to reproduce a 12-event backlog using an isolated SQLite queue and a real loopback HTTP receiver. Three events fail on the first drain. After replay, one receives a transient 503 before succeeding. The experiment checks every snapshot, ending with 12 delivered events, 16 completed attempts and three manual replays. It advances the worker clock for backoff and measures counts rather than throughput.

## Seven-day scope

1. Durable single-worker delivery with a real failure and retry demo.
2. Event submission and delivery-history API with producer idempotency.
3. PostgreSQL queue with worker leases and crash recovery.
4. Signed deliveries and receiver-side verification.
5. Failed-delivery inspection and controlled replay.
6. Delivery metrics and a reproducible backlog experiment.
7. Compose quickstart and a failure-recovery walkthrough.
