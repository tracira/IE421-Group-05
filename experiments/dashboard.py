"""Serve the live, loopback-only presentation dashboard."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from .evaluate import raft_venue_recovery_scenario
from .incident_recording import MAX_RECORDING_BYTES
from .incident_sessions import IncidentSessions, RequestError

ROOT = Path(__file__).resolve().parents[1]
API = "/api/incidents"
ASSETS = {
    "/": ("guided.html", "text/html; charset=utf-8"),
    "/demo": ("index.html", "text/html; charset=utf-8"),
    "/guided.css": ("guided.css", "text/css; charset=utf-8"),
    "/guided.js": ("guided.js", "text/javascript; charset=utf-8"),
    "/recording.js": ("recording.js", "text/javascript; charset=utf-8"),
}


class DashboardServer(ThreadingHTTPServer):
    def __init__(self, address, binary=ROOT / "build/oms"):
        self.binary = binary
        self.run_slot = threading.Lock()
        self.incidents = IncidentSessions(binary, self.run_slot)
        super().__init__(address, Dashboard)

    def server_close(self):
        try:
            self.incidents.shutdown()
        finally:
            super().server_close()


class Dashboard(BaseHTTPRequestHandler):
    def json_response(self, status, body):
        payload = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if urlsplit(self.path).path.startswith(API):
            self.incident_request()
            return
        asset = ASSETS.get(urlsplit(self.path).path)
        if asset is None:
            self.send_error(404)
            return
        filename, content_type = asset
        page = (ROOT / "dashboard" / filename).read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(page)))
        self.end_headers()
        self.wfile.write(page)

    def do_POST(self):
        if (self.headers.get_content_type() != "application/json" or
                self.headers.get("Origin") != f"http://127.0.0.1:{self.server.server_port}"):
            self.send_error(403)
            return
        if urlsplit(self.path).path.startswith(API):
            self.incident_request()
            return
        if self.path != "/run":
            self.send_error(404)
            return
        try:
            self.read_json()
        except RequestError as error:
            self.json_response(error.status, error.body)
            return
        if not self.server.run_slot.acquire(blocking=False):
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
                raft_venue_recovery_scenario(self.server.binary, emit)
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as error:
                emit("Demo failed", {"error": str(error)})
        finally:
            self.server.run_slot.release()

    def read_json(self, max_bytes=8192):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= max_bytes:
                raise ValueError
            body = json.loads(self.rfile.read(length)) if length else {}
            if not isinstance(body, dict):
                raise ValueError
            return body
        except ValueError as error:
            raise RequestError(400, f"Expected a JSON object of at most {max_bytes} bytes") from error

    def incident_request(self):
        try:
            status, body = self.route_incident()
        except RequestError as error:
            status, body = error.status, error.body
        try:
            self.json_response(status, body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def route_incident(self):
        url = urlsplit(self.path)
        parts = url.path.split("/")
        sessions = self.server.incidents
        if url.path == API:
            if self.command == "GET":
                return 200, sessions.discover()
            if self.read_json():
                raise RequestError(400, "This scenario takes no parameters")
            return 201, sessions.start().snapshot(0)
        if url.path == API + "/rerun" and self.command == "POST":
            return 201, sessions.start(self.read_json(MAX_RECORDING_BYTES)).snapshot(0)
        if parts[:3] != ["", "api", "incidents"] or len(parts) not in (4, 5):
            raise RequestError(404, "Unknown incident route")
        session = sessions.get(parts[3])
        if self.command == "GET" and len(parts) == 5:
            if parts[4] == "recording":
                return 200, session.recording()
            if parts[4] == "source" and session.source is not None:
                return 200, session.source
        if self.command == "GET" and len(parts) == 4:
            try:
                values = parse_qs(url.query, keep_blank_values=True).get("after", ["0"])
                after = int(values[0])
                if len(values) != 1 or after < 0:
                    raise ValueError
            except ValueError as error:
                raise RequestError(400, "after must be a nonnegative event sequence") from error
            return 200, session.snapshot(after)
        if self.command == "POST" and len(parts) == 5:
            if parts[4] == "actions":
                action = sessions.action(session, self.read_json())
                return (202 if action["status"] == "in_progress" else 200), action
            if parts[4] == "close":
                if self.read_json():
                    raise RequestError(400, "Close takes no parameters")
                result = sessions.close(session)
                return (200 if result["phase"] == "closed" else 202), result
        raise RequestError(404, "Unknown incident route")


if __name__ == "__main__":
    with DashboardServer(("127.0.0.1", 8421)) as server:
        print("OMS dashboard at http://127.0.0.1:8421", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
