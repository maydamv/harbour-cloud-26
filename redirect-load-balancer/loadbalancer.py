#!/usr/bin/env python3
"""Redirect (HTTP 302) load balancer for the StarHarbour app instances.

Instead of proxying traffic, this balancer answers every request with a
**302 Found** whose `Location` points at one healthy backend instance; the
client then talks to that instance directly. The balancer therefore only
carries the tiny redirect, never the payload.

It addresses the four points of the task:

1. HTTP 302  -> every non-admin request gets a 302 to a chosen backend,
   keeping the original path + query string.
2. Service discovery -> the backend list comes from the BACKENDS env var
   (static config), and backends can also self-register at POST /lb/register.
3. Health check -> a background thread polls each backend's health URL and
   only healthy backends are eligible. A backend must pass/fail a few checks
   in a row to flip state (avoids flapping).
4. Algorithm -> round-robin across the healthy backends (random is also
   available via ALGORITHM=random).

Standard library only.

Run:
    BACKENDS="http://localhost:8080,http://localhost:8081" python loadbalancer.py
"""
import json
import os
import random
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import request as urlrequest

# --- static configuration ---------------------------------------------------
LB_PORT = int(os.getenv("LB_PORT", "8090"))
ALGORITHM = os.getenv("ALGORITHM", "round_robin")  # round_robin | random
HEALTH_PATH = os.getenv("HEALTH_PATH", "/")
HEALTH_INTERVAL = float(os.getenv("HEALTH_INTERVAL", "3"))
HEALTH_TIMEOUT = float(os.getenv("HEALTH_TIMEOUT", "2"))
HEALTHY_THRESHOLD = int(os.getenv("HEALTHY_THRESHOLD", "1"))    # passes to mark up
UNHEALTHY_THRESHOLD = int(os.getenv("UNHEALTHY_THRESHOLD", "2"))  # fails to mark down

_DEFAULT_BACKENDS = "http://localhost:8080,http://localhost:8081"


class Backend:
    def __init__(self, url: str):
        self.url = url.rstrip("/")
        self.healthy = False
        self.ok_streak = 0
        self.fail_streak = 0
        self.redirects = 0  # how many clients we sent here (for visibility)


class Registry:
    """Thread-safe list of backends + the routing decision."""

    def __init__(self, urls):
        self._lock = threading.Lock()
        self._backends = [Backend(u) for u in urls]
        self._rr = 0

    def add(self, url: str) -> bool:
        with self._lock:
            if any(b.url == url.rstrip("/") for b in self._backends):
                return False
            self._backends.append(Backend(url))
            return True

    def all(self):
        with self._lock:
            return list(self._backends)

    def pick(self):
        """Return the next healthy backend, or None if none are healthy."""
        with self._lock:
            healthy = [b for b in self._backends if b.healthy]
            if not healthy:
                return None
            if ALGORITHM == "random":
                chosen = random.choice(healthy)
            else:  # round_robin
                chosen = healthy[self._rr % len(healthy)]
                self._rr += 1
            chosen.redirects += 1
            return chosen

    def record_health(self, backend: Backend, ok: bool):
        with self._lock:
            if ok:
                backend.ok_streak += 1
                backend.fail_streak = 0
                if not backend.healthy and backend.ok_streak >= HEALTHY_THRESHOLD:
                    backend.healthy = True
                    print(f"[health] {backend.url} -> UP")
            else:
                backend.fail_streak += 1
                backend.ok_streak = 0
                if backend.healthy and backend.fail_streak >= UNHEALTHY_THRESHOLD:
                    backend.healthy = False
                    print(f"[health] {backend.url} -> DOWN")


def check(backend: Backend) -> bool:
    """Active health check: GET the health URL, healthy if it answers < 400."""
    try:
        req = urlrequest.Request(backend.url + HEALTH_PATH, method="GET")
        with urlrequest.urlopen(req, timeout=HEALTH_TIMEOUT) as resp:
            return resp.status < 400
    except Exception:
        return False


def health_loop(registry: Registry):
    while True:
        for backend in registry.all():
            registry.record_health(backend, check(backend))
        time.sleep(HEALTH_INTERVAL)


def make_handler(registry: Registry):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        # all HTTP methods funnel through the same routing logic
        def do_GET(self): self._route()
        def do_POST(self): self._route()
        def do_PUT(self): self._route()
        def do_DELETE(self): self._route()
        def do_PATCH(self): self._route()

        def _route(self):
            if self.path.startswith("/lb/"):
                return self._admin()
            backend = registry.pick()
            if backend is None:
                return self._json(503, {"error": "no healthy backends available"})
            # keep the original path + query, just swap the host
            location = backend.url + self.path
            self.send_response(302)
            self.send_header("Location", location)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _admin(self):
            if self.path == "/lb/status":
                return self._json(200, {
                    "algorithm": ALGORITHM,
                    "backends": [
                        {"url": b.url, "healthy": b.healthy, "redirects": b.redirects}
                        for b in registry.all()
                    ],
                })
            if self.path == "/lb/register" and self.command == "POST":
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length) or "{}")
                url = body.get("url", "")
                added = registry.add(url) if url else False
                return self._json(200 if added else 400,
                                  {"added": added, "url": url})
            return self._json(404, {"error": "unknown admin endpoint"})

        def _json(self, status, payload):
            data = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, fmt, *args):  # quieter logs
            pass

    return Handler


def main():
    urls = [u.strip() for u in os.getenv("BACKENDS", _DEFAULT_BACKENDS).split(",") if u.strip()]
    registry = Registry(urls)
    print(f"redirect load balancer on :{LB_PORT}  algorithm={ALGORITHM}")
    print("backends:", [b.url for b in registry.all()])

    threading.Thread(target=health_loop, args=(registry,), daemon=True).start()

    server = ThreadingHTTPServer(("127.0.0.1", LB_PORT), make_handler(registry))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
