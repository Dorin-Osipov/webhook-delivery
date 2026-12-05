"""Local producer API and webhook delivery worker."""
import argparse
import os
from contextlib import closing, contextmanager
from http import HTTPStatus
import json
import re
import sqlite3
import time
from wsgiref.simple_server import make_server

from delivery import KeyConflict, Worker
from operations import failures, metrics
from signing import decode_secret


@contextmanager
def open_worker(database, destination, *, signing_key=None):
    if database.startswith(("postgresql://", "postgres://")):
        import psycopg
        from psycopg.rows import dict_row
        from pgqueue import PostgresWorker

        with psycopg.connect(database, autocommit=True, row_factory=dict_row) as db:
            yield PostgresWorker(db, destination, signing_key=signing_key)
    else:
        with closing(sqlite3.connect(database)) as db:
            yield Worker(db, destination, signing_key=signing_key)


def application(database, destination):
    def handle(env):
        method, path = env["REQUEST_METHOD"], env["PATH_INFO"]
        if method == "POST" and path == "/events":
            key = env.get("HTTP_IDEMPOTENCY_KEY", "")
            if not re.fullmatch(r"[!-~]{1,128}", key):
                return 400, {"error": "Expected a printable Idempotency-Key (1-128 characters)"}
            if env.get("CONTENT_TYPE", "").split(";")[0].strip().lower() != "application/json":
                return 415, {"error": "Expected application/json"}
            length = env.get("CONTENT_LENGTH", "")
            if not length.isascii() or not length.isdigit() or len(length) > 12:
                return 400, {"error": "Expected a valid Content-Length"}
            if int(length) > 65536:
                return 413, {"error": "Event exceeds 64 KiB"}
            try:
                payload = json.loads(env["wsgi.input"].read(int(length)).decode("utf-8"))
                if not isinstance(payload, dict):
                    return 400, {"error": "Expected a JSON object"}
                with open_worker(database, destination) as worker:
                    event_id, created = worker.submit(key, payload)
            except KeyConflict as exc:
                return 409, {"error": str(exc)}
            except (ValueError, RecursionError):
                return 400, {"error": "Expected a valid UTF-8 JSON object"}
            return (201 if created else 200), {"id": event_id}

        if method == "GET" and path == "/metrics":
            with open_worker(database, destination) as worker:
                return 200, metrics(worker.db)

        if method == "GET" and re.fullmatch(r"/events/[^/]+", path):
            with open_worker(database, destination) as worker:
                result = worker.inspect(path.rsplit("/", 1)[1])
            if result is not None:
                return 200, result
        return 404, {"error": "Resource not found"}

    def app(env, start_response):
        status, body = handle(env)
        data = json.dumps(body).encode()
        headers = [("Content-Type", "application/json"), ("Content-Length", str(len(data)))]
        if status == 201:
            headers.append(("Location", "/events/" + body["id"]))
        start_response(f"{status} {HTTPStatus(status).phrase}", headers)
        return [data]

    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["serve", "work", "failures", "replay"])
    parser.add_argument("--db", default=os.environ.get("WEBHOOK_DATABASE", "queue.db"))
    parser.add_argument("--destination")
    parser.add_argument("--event")
    parser.add_argument("--after-attempt", type=int)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    if args.mode in ("serve", "work") and not args.destination:
        parser.error("--destination is required for serve and work")
    if args.mode == "replay" and not (args.event and args.after_attempt and args.after_attempt > 0):
        parser.error("replay requires --event and a positive --after-attempt")
    key = None
    if args.mode == "work" and "WEBHOOK_SIGNING_SECRET" in os.environ:
        try:
            key = decode_secret(os.environ["WEBHOOK_SIGNING_SECRET"])
        except ValueError as exc:
            parser.error(str(exc))
    # Inspection and replay only access the queue. Delivery uses the worker's configured URL.
    with open_worker(args.db, args.destination or "http://localhost", signing_key=key) as worker:
        if args.mode == "failures":
            print(json.dumps(failures(worker.db), indent=2))
            return
        if args.mode == "replay":
            if not worker.replay(args.event, args.after_attempt):
                parser.exit(1, "Event is not failed at the specified attempt.\n")
            print(json.dumps({"id": args.event, "replayed_after": args.after_attempt}))
            return
        if args.mode == "serve":
            with make_server(args.bind, args.port, application(args.db, args.destination)) as server:
                server.serve_forever()
        else:
            while True:
                if worker.run_one() is None:
                    time.sleep(0.2)


if __name__ == "__main__":
    main()
