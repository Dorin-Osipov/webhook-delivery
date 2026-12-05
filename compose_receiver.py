"""Local walkthrough fixture: each demo event encounters three transient failures."""
from collections import Counter
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os

from signing import decode_secret, verified


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/events":
            self.send_error(404)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if not verified(self.server.key, self.headers, body):
            self.send_error(401)
            return
        event = self.headers["Webhook-Id"]
        status = 204
        if json.loads(body).get("type") == "walkthrough.recovery":
            self.server.counts[event] += 1
            if self.server.counts[event] <= 3:
                status = 503
            else:
                del self.server.counts[event]
        self.send_response(status)
        self.end_headers()


if __name__ == "__main__":
    with HTTPServer(("0.0.0.0", 9000), Receiver) as server:
        server.key = decode_secret(os.environ["WEBHOOK_SIGNING_SECRET"])
        server.counts = Counter()
        server.serve_forever()
