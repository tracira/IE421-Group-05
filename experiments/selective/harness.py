"""Venue-order oracle and TCP controls for selective recovery experiments."""

import socketserver
import threading
import time
from contextlib import contextmanager

from experiments.evaluate import rpc


class VenueOracle:
    def __init__(self, limit, desk_limit=None):
        self.desk_limit = desk_limit
        self.limit = limit
        self.owner = None
        self.orders = {}
        self.receipts = {}
        self.admitted_at = {}
        self.admissions = 0

    def exposure(self, instrument):
        net = 0
        working = 0
        for symbol, side, quantity, filled, terminal in self.orders.values():
            if symbol == instrument:
                net += side * filled
                working += 0 if terminal else quantity - filled
        return abs(net) + working

    def record(self, command, reply):
        if not reply.startswith("OK"):
            return
        fields = command.split()
        if fields[0] == "GATEWAY_CLAIM":
            self.owner = tuple(fields[2:])
            return
        if fields[0] == "FENCED":
            assert tuple(fields[2:4]) == self.owner, (command, self.owner)
            fields = fields[4:]
        verb = fields[0]
        if verb not in ("SUBMIT", "FILL", "CANCEL"):
            return
        _, request, order, *args = fields
        if request in self.receipts:
            assert fields == self.receipts[request], fields
            return
        self.receipts[request] = fields
        if verb == "SUBMIT":
            quantity, instrument, side, _ = args
            quantity = int(quantity)
            assert order not in self.orders, order
            accepted = reply.split()[4] == "OPEN"
            if accepted:
                actual = self.exposure(instrument)
                assert actual + quantity <= self.limit, (command, actual, self.limit)
                if self.desk_limit is not None:
                    desk = sum(self.exposure(symbol) for symbol in {row[0] for row in self.orders.values()})
                    assert desk + quantity <= self.desk_limit, (command, desk, self.desk_limit)
                self.admissions += 1
                self.admitted_at[request] = time.perf_counter_ns()
            self.orders[order] = [instrument, 1 if side == "BUY" else -1, quantity, 0, not accepted]
        elif verb == "FILL":
            entry = self.orders[order]
            entry[3] += int(args[0])
            assert entry[3] <= entry[2], command
            entry[4] = entry[3] == entry[2]
        else:
            self.orders[order][4] = True


class VenueProxy(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, exchange, risk_limit, latency_ms, desk_limit=None):
        self.exchange = exchange
        self.delay = latency_ms / 1000
        self.oracle = VenueOracle(risk_limit, desk_limit)
        self.lock = threading.Lock()
        self.records = []
        self.error = None
        self.drop = None
        self.pause = None
        self.paused = threading.Event()
        self.resume = threading.Event()
        super().__init__(("127.0.0.1", 0), VenueProxyHandler)

    @property
    def port(self):
        return self.server_address[1]

    def forward(self, command, *, node=False):
        with self.lock:
            result = rpc(self.exchange, command)
            self.oracle.record(command, result)
            self.records.append((node, command, result))
            return result

    def rpc_count(self):
        with self.lock:
            return sum(node for node, _, _ in self.records)

    def checked(self):
        if self.error is not None:
            raise AssertionError("venue admission oracle or proxy failed") from self.error


class VenueProxyHandler(socketserver.StreamRequestHandler):
    def handle(self):
        proxy = self.server
        try:
            line = self.rfile.readline(16386)
            if not line.endswith(b"\n"):
                return
            command = line.decode("ascii").rstrip("\n")
            if proxy.delay:
                time.sleep(proxy.delay)
            reply = proxy.forward(command, node=True)
            if proxy.drop is not None and proxy.drop(command):
                proxy.drop = None
                return
            if proxy.pause is not None and proxy.pause(command):
                proxy.pause = None
                proxy.paused.set()
                proxy.resume.wait(timeout=10)
            self.wfile.write((reply + "\n").encode("ascii"))
        except OSError:
            # A terminated OMS may disconnect while the proxy is returning its reply.
            return
        except Exception as error:
            proxy.error = error


@contextmanager
def venue_proxy(exchange, risk_limit, latency_ms=0, desk_limit=None):
    with VenueProxy(exchange, risk_limit, latency_ms, desk_limit) as proxy:
        worker = threading.Thread(target=proxy.serve_forever, kwargs={"poll_interval": .02})
        worker.start()
        try:
            yield proxy
        finally:
            proxy.resume.set()
            proxy.shutdown()
            worker.join()
            proxy.checked()
