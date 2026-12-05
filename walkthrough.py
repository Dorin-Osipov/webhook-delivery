"""Exercise the local Compose API, operator CLI and signed delivery worker."""
import json
import subprocess
import sys
import time
from urllib.request import Request, urlopen
from uuid import uuid4


BASE = "http://127.0.0.1:8000"


def read(request):
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def await_state(event, expected):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        detail = read(f"{BASE}/events/{event}")
        if detail["state"] == expected:
            return detail["attempts"]
        time.sleep(0.2)
    raise RuntimeError(f"Expected {expected} for {event}, last response: {detail}")


def main():
    request = Request(f"{BASE}/events", data=b'{"type":"walkthrough.recovery"}',
                      headers={"Content-Type": "application/json", "Idempotency-Key": str(uuid4())})
    event = read(request)["id"]
    if read(request)["id"] != event:
        raise RuntimeError("Producer retry returned a different event")
    attempts = await_state(event, "failed")
    if [a["status"] for a in attempts] != [503, 503, 503]:
        raise RuntimeError(f"Unexpected failure history: {attempts}")
    print(f"{event} reached failed after three HTTP 503 responses.", flush=True)

    subprocess.run([sys.executable, "api.py", "replay", "--event", event,
                    "--after-attempt", str(attempts[-1]["number"])], check=True)
    history = await_state(event, "delivered")
    if history[:-1] != attempts or (history[-1]["number"], history[-1]["status"]) != (4, 204):
        raise RuntimeError(f"Unexpected recovery history: {history}")
    print(f"{event} delivered on attempt 4 (HTTP 204).")
    print("Queue totals:", json.dumps(read(f"{BASE}/metrics")))


if __name__ == "__main__":
    main()
