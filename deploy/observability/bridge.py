"""Serve fresh metrics snapshots and receive local Alertmanager notifications."""

from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Lock
from time import time

FILES = {"/fleetpilot": "fleetpilot.prom", "/workload": "workload.prom"}
DIRECTORY = Path("/exchange")
RECEIPTS = deque(maxlen=200)
LOCK = Lock()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, status, body, content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/notifications":
            with LOCK:
                data = json.dumps(list(RECEIPTS)).encode()
            self.respond(200, data)
        elif self.path in FILES:
            try:
                with (DIRECTORY / FILES[self.path]).open("rb") as stream:
                    import os
                    if time() - os.fstat(stream.fileno()).st_mtime > 20:
                        raise OSError("stale telemetry")
                    data = stream.read(2_000_001)
                if not data or len(data) > 2_000_000:
                    raise OSError("invalid telemetry size")
            except OSError:
                self.respond(503, b'{"error":"telemetry unavailable"}')
            else:
                self.respond(200, data, "text/plain; version=0.0.4; charset=utf-8")
        else:
            self.respond(404, b"{}")

    def do_POST(self):
        if self.path != "/notification":
            self.respond(404, b"{}")
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 131072:
                raise ValueError
            payload = json.loads(self.rfile.read(size))
            alerts = [{"alertname": entry["labels"]["alertname"], "status": entry["status"],
                       "fingerprint": entry["fingerprint"], "startsAt": entry["startsAt"], "endsAt": entry["endsAt"]}
                      for entry in payload["alerts"]]
            record = {"received_at": time(), "status": payload["status"], "alerts": alerts}
        except (KeyError, ValueError, TypeError):
            self.respond(400, b"{}")
            return
        with LOCK:
            RECEIPTS.append(record)
        self.respond(200, b"{}")


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 9094), Handler).serve_forever()
