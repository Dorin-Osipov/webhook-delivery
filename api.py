"""Local producer API and single-worker command for a shared SQLite queue."""
import argparse
from contextlib import closing
from http import HTTPStatus
import json
import re
import sqlite3
import time
from wsgiref.simple_server import make_server

from delivery import KeyConflict, Worker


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
                with closing(sqlite3.connect(database)) as db:
                    event_id, created = Worker(db, destination).submit(key, payload)
            except KeyConflict as exc:
                return 409, {"error": str(exc)}
            except (ValueError, RecursionError):
                return 400, {"error": "Expected a valid UTF-8 JSON object"}
            return (201 if created else 200), {"id": event_id}

        if method == "GET" and re.fullmatch(r"/events/[^/]+", path):
            with closing(sqlite3.connect(database)) as db:
                result = Worker(db, destination).inspect(path.rsplit("/", 1)[1])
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
    parser.add_argument("mode", choices=["serve", "work"])
    parser.add_argument("--db", default="queue.db")
    parser.add_argument("--destination", required=True)
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    with closing(sqlite3.connect(args.db)) as db:
        worker = Worker(db, args.destination)
        if args.mode == "serve":
            with make_server("127.0.0.1", args.port, application(args.db, args.destination)) as server:
                server.serve_forever()
        else:
            while True:
                if worker.run_one() is None:
                    time.sleep(0.2)


if __name__ == "__main__":
    main()
