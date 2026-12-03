"""Serve the live, loopback-only presentation dashboard."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from evaluate import raft_venue_recovery_scenario

ROOT = Path(__file__).resolve().parents[1]
RUN = threading.Lock()


class Dashboard(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/":
            self.send_error(404)
            return
        page = (ROOT / "dashboard/index.html").read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(page)))
        self.end_headers()
        self.wfile.write(page)

    def do_POST(self):
        if self.path != "/run":
            self.send_error(404)
            return
        if (self.headers.get("Content-Type") != "application/json" or
                self.headers.get("Origin") != "http://127.0.0.1:8421"):
            self.send_error(403)
            return
        if not RUN.acquire(blocking=False):
            self.send_error(409, "A demo is already running")
            return
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()

            def emit(title, fields):
                self.wfile.write((json.dumps(dict(title=title, **fields)) + "\n").encode())
                self.wfile.flush()

            try:
                raft_venue_recovery_scenario(ROOT / "build/oms", emit)
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as error:
                emit("Demo failed", {"error": str(error)})
        finally:
            RUN.release()


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 8421), Dashboard) as server:
        print("OMS dashboard at http://127.0.0.1:8421", flush=True)
        server.serve_forever()
