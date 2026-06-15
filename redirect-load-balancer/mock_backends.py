#!/usr/bin/env python3
"""Tiny mock backends for testing the load balancer without running the real
Java app. Each port returns 200 and says which backend answered.

    python mock_backends.py 8081 8082 8083
"""
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def make_handler(port):
    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            body = f"hello from backend on port {port}\n".encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    return H


def serve(port):
    ThreadingHTTPServer(("127.0.0.1", port), make_handler(port)).serve_forever()


def main():
    ports = [int(p) for p in sys.argv[1:]] or [8081, 8082]
    for p in ports:
        threading.Thread(target=serve, args=(p,), daemon=True).start()
        print(f"mock backend listening on :{p}")
    print("Ctrl+C to stop")
    threading.Event().wait()


if __name__ == "__main__":
    main()
