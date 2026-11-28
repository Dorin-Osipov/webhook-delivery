# Webhook Delivery Worker

What happens when a supplier is approved but the partner system is offline? This Python worker stores the notification in SQLite, retries transient failures, and records each attempt under a stable event ID.

## Try a failed delivery

With Python 3.11+ run:

```sh
python demo.py
python -m unittest -v
```

The demo starts a loopback HTTP receiver. Its first response is 503. About a second later it accepts the same event with 204. Both lines show the same event ID. The demo uses a temporary database and cleans up after itself.

## Submit and inspect an event

Run these commands in separate terminals from the same directory. Point both at the same SQLite file and use your receiver's URL. The API listens on localhost and assumes one trusted producer namespace. Run one worker per database.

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

## Delivery contract

- The operator configures one destination for the queue. Keep that destination stable across restarts. Producers supply JSON payloads.
- A 2xx response completes delivery. Network errors, HTTP 408, 429 and 5xx trigger up to two retries, after one and two seconds. Other responses end delivery immediately. Redirects are recorded as responses.
- The worker commits the attempt and the next queue state together. If the process stops after the receiver accepts a request but before that commit, the same event can arrive again. Receivers can use the stable `Webhook-Id` to deduplicate.
- Run one worker per database. The restart test reopens a file-backed database between attempts and verifies the receiver sees the same payload and ID.

## Seven-day scope

1. Durable single-worker delivery with a real failure and retry demo.
2. Event submission and delivery-history API with producer idempotency.
3. PostgreSQL queue with worker leases and crash recovery.
4. Signed deliveries and receiver-side verification.
5. Failed-delivery inspection and controlled replay.
6. Delivery metrics and a reproducible backlog experiment.
7. Compose quickstart and a failure-recovery walkthrough.
