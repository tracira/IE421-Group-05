#!/usr/bin/env python3
"""Drive the OMS over TCP with synthetic orders and process/network faults."""

import argparse
import json
import math
import platform
import random
import socket
import socketserver
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path


def rpc(port, command, timeout=10):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout) as client:
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            client.sendall((command + "\n").encode("ascii"))
            with client.makefile("rb") as stream:
                reply = stream.readline()
    except TimeoutError as error:
        raise TimeoutError(f"port {port} timed out during {command}") from error
    if not reply.endswith(b"\n"):
        raise ConnectionError(f"port {port} closed during {command}")
    return reply.decode("ascii").rstrip("\n")


def expect(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {expected!r}, got {actual!r}")
    return actual


def ok(reply):
    if reply != "OK" and not reply.startswith("OK "):
        raise AssertionError(f"expected success, got {reply!r}")
    return reply


def new_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def endpoint(port):
    return f"127.0.0.1:{port}"


class Lab:
    def __init__(self, binary, directory):
        self.binary = binary
        self.directory = Path(directory)
        self.children = {}
        self.ports = set()

    def close(self):
        for name in list(self.children):
            self.kill(name)

    def kill(self, name):
        process = self.children.pop(name)
        if process.poll() is None:
            process.kill()
        return process.wait(timeout=5)

    def launch(self, name, component, port, wal, *flags):
        log_path = self.directory / f"{name}.log"
        command = [
            str(self.binary), component, "--listen", endpoint(port), "--wal", str(wal), *flags
        ]
        with log_path.open("ab") as log:
            process = subprocess.Popen(command, stdout=log, stderr=log)
        self.children[name] = process
        return process, log_path

    def start(self, name, component, *, port=None, wal=None, flags=()):
        if port is None:
            port = new_port()
            while port in self.ports:
                port = new_port()
        self.ports.add(port)
        wal = wal if wal is not None else self.directory / f"{name}.wal"
        process, log = self.launch(name, component, port, wal, *flags)
        deadline = time.monotonic() + 10
        while process.poll() is None and time.monotonic() < deadline:
            try:
                ok(rpc(port, "STATUS", timeout=0.5))
                return port
            except OSError:
                time.sleep(0.002)
        raise RuntimeError(f"{name} failed to start\n{log.read_text()}")

    def node(self, name, exchange, *, role="primary", mode="sync", peer=None, **kwargs):
        flags = ["--exchange", endpoint(exchange), "--role", role, "--mode", mode]
        if peer is not None:
            flags += ["--peer", endpoint(peer)]
        return self.start(name, "node", flags=flags, **kwargs)


@contextmanager
def lab(binary):
    with tempfile.TemporaryDirectory(prefix="oms-evaluation-") as directory:
        cluster = Lab(binary, directory)
        try:
            yield cluster
        except BaseException:
            for log in cluster.directory.glob("*.log"):
                if contents := log.read_text():
                    print(f"[{log.name}] {contents.rstrip()}", flush=True)
            raise
        finally:
            cluster.close()


class Link(socketserver.ThreadingTCPServer):
    """A controllable TCP link between the primary and its backup."""

    daemon_threads = True

    def __init__(self, target):
        self.target = target
        self.cut = threading.Event()
        self.drop_append_reply = threading.Event()
        super().__init__(("127.0.0.1", 0), LinkHandler)

    @property
    def port(self):
        return self.server_address[1]


class LinkHandler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(2)
        frame = self.rfile.readline(16386)
        if not frame.endswith(b"\n") or self.server.cut.is_set():
            return
        try:
            reply = rpc(self.server.target, frame.decode("ascii").rstrip("\n"), timeout=2)
            if frame.startswith(b"APPEND ") and self.server.drop_append_reply.is_set():
                self.server.drop_append_reply.clear()
                return
            self.wfile.write((reply + "\n").encode("ascii"))
        except OSError:
            pass


@contextmanager
def link_to(target):
    with Link(target) as link:
        worker = threading.Thread(target=link.serve_forever, kwargs={"poll_interval": 0.02})
        worker.start()
        try:
            yield link
        finally:
            link.shutdown()
            worker.join()


def venue_fill(exchange, request_id, order_id, quantity):
    reply = ok(rpc(exchange, f"FILL {request_id} {order_id} {quantity}"))
    if not reply.startswith("OK R "):
        raise AssertionError(f"expected a venue report, got {reply!r}")
    return "REPORT " + reply.removeprefix("OK R ")


def local_recovery(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        primary = cluster.node("primary", exchange)
        expect(rpc(exchange, "DROP_NEXT SUBMIT"), "OK")
        expect(rpc(primary, "SUBMIT s1 a 10"), "ERR UNAVAILABLE")
        expect(rpc(primary, "GET a"), "OK a PENDING_NEW 0 10 0")
        expect(rpc(exchange, "GET a"), "OK a OPEN 0 10 1")

        # Restart the simulator too. Its original decision must survive a new limit.
        cluster.kill("exchange")
        cluster.start("exchange", "exchange", port=exchange, flags=("--max-quantity", "3"))
        started = time.perf_counter()
        cluster.kill("primary")
        wal = cluster.directory / "primary.wal"
        with wal.open("ab") as stream:
            stream.write(b"OMS1\x20")
        cluster.node("primary", exchange, port=primary)
        expect(rpc(primary, "GET a"), "OK a OPEN 0 10 1")
        recovery_ms = (time.perf_counter() - started) * 1000
        expect(rpc(primary, "SUBMIT s1 a 10"), "OK a OPEN 0 10 1")
        expect(rpc(primary, "SUBMIT s1 b 10"), "ERR REQUEST_CONFLICT")
        expect(rpc(primary, "SUBMIT different a 10"), "ERR ORDER_CONFLICT")
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 1 1")

        first = venue_fill(exchange, "f1", "a", 3)
        second = venue_fill(exchange, "f2", "a", 4)
        expect(venue_fill(exchange, "f1", "a", 3), first)
        expect(rpc(primary, second), "ERR REPORT_GAP")
        expect(rpc(primary, first), "OK a PARTIAL 3 10 2")
        expect(rpc(primary, first), "OK a PARTIAL 3 10 2")
        expect(rpc(primary, "REPORT a 2 PARTIAL 2"), "ERR REPORT_CONFLICT")
        expect(rpc(primary, "RECONCILE a"), "OK a PARTIAL 7 10 3")
        expect(rpc(exchange, "DROP_NEXT CANCEL"), "OK")
        expect(rpc(primary, "CANCEL c1 a"), "ERR UNAVAILABLE")
        expect(rpc(primary, "GET a"), "OK a PENDING_CANCEL 7 10 3")
        expect(rpc(primary, "CANCEL c1 a"), "OK a CANCELLED 7 10 4")
        expect(rpc(primary, "SUBMIT rejected denied 4"), "OK denied REJECTED 0 4 1")
        expect(rpc(primary, "GET a"), rpc(exchange, "GET a"))
        expect(rpc(primary, "GET denied"), rpc(exchange, "GET denied"))
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 2 5")

        cluster.kill("primary")
        # Corrupt a complete frame separately from the incomplete tail above.
        data = bytearray(wal.read_bytes())
        data[12] ^= 1
        wal.write_bytes(data)
        process, log = cluster.launch("primary", "node", primary, wal,
                                      "--exchange", endpoint(exchange))
        expect(process.wait(timeout=5), 1)
        if "WAL checksum mismatch" not in log.read_text():
            raise AssertionError("a damaged complete WAL record was not diagnosed")
        return round(recovery_ms, 3)


def reconciliation_isolates_order_failure(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        primary = cluster.node("primary", exchange)
        expect(rpc(primary, "RECONCILE"), "OK 0")
        expect(rpc(exchange, "SUBMIT reused venue-only 10"), "OK R venue-only 1 OPEN 0")
        expect(rpc(primary, "SUBMIT reused a-conflict 10"), "ERR EXCHANGE_REQUEST_CONFLICT")
        expect(rpc(exchange, "DROP_NEXT SUBMIT"), "OK")
        expect(rpc(primary, "SUBMIT s2 b-pending 20"), "ERR UNAVAILABLE")
        expect(rpc(primary, "GET b-pending"), "OK b-pending PENDING_NEW 0 20 0")

        expect(rpc(primary, "RECONCILE"), "OK 1 FAILED 1 a-conflict=EXCHANGE_REQUEST_CONFLICT")
        expect(rpc(primary, "GET b-pending"), rpc(exchange, "GET b-pending"))
        expect(rpc(primary, "GET a-conflict"), "OK a-conflict PENDING_NEW 0 10 0")
        expect(rpc(primary, "RECONCILE a-conflict"), "ERR EXCHANGE_REQUEST_CONFLICT")
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 2 2")

        expect(rpc(exchange, "DROP_NEXT SUBMIT"), "OK")
        expect(rpc(primary, "SUBMIT s3 c-restart 30"), "ERR UNAVAILABLE")
        expect(rpc(primary, "GET c-restart"), "OK c-restart PENDING_NEW 0 30 0")
        cluster.kill("primary")
        cluster.node("primary", exchange, port=primary)
        expect(rpc(primary, "GET c-restart"), rpc(exchange, "GET c-restart"))
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 3 3")

        cluster.kill("exchange")
        expect(rpc(primary, "RECONCILE"), "ERR UNAVAILABLE")


def replica_failover(binary, mode):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        backup = cluster.node("backup", exchange, role="backup")
        with link_to(backup) as link:
            primary = cluster.node("primary", exchange, peer=link.port, mode=mode)
            expect(rpc(primary, "SUBMIT stable stable 12"), "OK stable OPEN 0 12 1")
            expect(rpc(primary, "SYNC"), "OK 2")
            expect(rpc(backup, "GET stable"), "OK stable OPEN 0 12 1")
            link.cut.set()
            suffix_reply = rpc(primary, "SUBMIT suffix suffix 13")
            venue_before = rpc(exchange, "GET suffix")
            if mode == "sync":
                expect(suffix_reply, "ERR UNAVAILABLE")
                expect(venue_before, "ERR UNKNOWN_ORDER")
            else:
                expect(suffix_reply, "OK suffix OPEN 0 13 1")
                expect(venue_before, suffix_reply)

            started = time.perf_counter()
            cluster.kill("primary")
            expect(rpc(backup, "PROMOTE"), "OK PRIMARY")
            expect(rpc(backup, "GET stable"), "OK stable OPEN 0 12 1")
            expect(rpc(backup, "SUBMIT after after 8"), "OK after OPEN 0 8 1")
            recovery_ms = (time.perf_counter() - started) * 1000
            expect(rpc(backup, "GET suffix"), "ERR UNKNOWN_ORDER")
            expect(rpc(backup, "SUBMIT suffix suffix 13"), "OK suffix OPEN 0 13 1")
            expect(rpc(exchange, "STATUS"), "OK EXCHANGE 3 3")

        # The old log can have an uncommitted or divergent suffix. Preserve it
        # and seed a new standby from the promoted primary's authoritative log.
        fresh_wal = cluster.directory / "rejoined.wal"
        cluster.node("rejoined", exchange, role="backup", port=primary, wal=fresh_wal)
        cluster.kill("backup")
        cluster.node("backup", exchange, role="backup", port=backup, peer=primary, mode=mode)
        if not rpc(backup, "STATUS").startswith("OK PRIMARY "):
            raise AssertionError("promotion did not persist")
        expect(rpc(backup, "SYNC"), "OK 6")
        for order_id in ("stable", "after", "suffix"):
            expected = rpc(exchange, f"GET {order_id}")
            expect(rpc(backup, f"GET {order_id}"), expected)
            expect(rpc(primary, f"GET {order_id}"), expected)
        expect((cluster.directory / "backup.wal").read_bytes(), fresh_wal.read_bytes())
        return {
            "recovery_ms": round(recovery_ms, 3),
            "acknowledged_orders_absent_before_retry": int(suffix_reply.startswith("OK ")),
            "rejoined_orders_matching_venue": 3,
        }


def replication_retry(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        backup = cluster.node("backup", exchange, role="backup")
        initial_digest = ok(rpc(backup, "HEAD")).split()[2]
        with link_to(backup) as link:
            primary = cluster.node("primary", exchange, peer=link.port)
            link.drop_append_reply.set()
            expect(rpc(primary, "SUBMIT s1 a 8"), "ERR UNAVAILABLE")
            expect(rpc(backup, "GET a"), "OK a PENDING_NEW 0 8 0")
            expect(rpc(exchange, "GET a"), "ERR UNKNOWN_ORDER")
            expect(rpc(primary, "SUBMIT s1 a 8"), "OK a OPEN 0 8 1")
            expect(rpc(backup, "APPEND 2 0 C,c1,a"), "ERR DIVERGED")
            expect(rpc(backup, f"APPEND 1 {initial_digest} S,s1,a,9"), "ERR DIVERGED")
            if not ok(rpc(backup, f"APPEND 1 {initial_digest} S,s1,a,8")).startswith("OK 1 "):
                raise AssertionError("duplicate replication did not return the original index")
            expect(rpc(backup, "GET a"), "OK a OPEN 0 8 1")

            cluster.kill("backup")
            expect(rpc(primary, "SYNC"), "ERR UNAVAILABLE")
            fresh_wal = cluster.directory / "replacement.wal"
            cluster.node("backup", exchange, role="backup", port=backup, wal=fresh_wal)
            expect(rpc(primary, "SYNC"), "OK 2")
            expect(rpc(backup, "GET a"), "OK a OPEN 0 8 1")
            expect(fresh_wal.read_bytes(), (cluster.directory / "primary.wal").read_bytes())

            # Lose the venue's acknowledgement after the replicated intent
            # reaches it. Promotion must recover that order without a retry.
            expect(rpc(exchange, "DROP_NEXT SUBMIT"), "OK")
            expect(rpc(primary, "SUBMIT s2 b 9"), "ERR UNAVAILABLE")
            expect(rpc(backup, "GET b"), "OK b PENDING_NEW 0 9 0")
            cluster.kill("primary")
            expect(rpc(backup, "PROMOTE"), "OK PRIMARY")
            expect(rpc(backup, "GET b"), "OK b OPEN 0 9 1")
            expect(rpc(exchange, "STATUS"), "OK EXCHANGE 2 2")
            expect(rpc(backup, "HEAD"), "ERR NOT_BACKUP")


def async_catchup(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        backup = cluster.node("backup", exchange, role="backup")
        with link_to(backup) as link:
            link.cut.set()
            primary = cluster.node("primary", exchange, peer=link.port, mode="async")
            expect(rpc(primary, "SUBMIT s1 a 8"), "OK a OPEN 0 8 1")
            expect(rpc(backup, "GET a"), "ERR UNKNOWN_ORDER")
            link.cut.clear()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if rpc(backup, "GET a") == "OK a OPEN 0 8 1":
                    return
                time.sleep(0.005)
            raise AssertionError("the asynchronous backup did not catch up after link restoration")


def replicated_restart(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        backup = cluster.node("backup", exchange, role="backup")
        primary = cluster.node("primary", exchange, peer=backup)
        expect(rpc(primary, "SUBMIT s1 partial 10"), "OK partial OPEN 0 10 1")
        partial = venue_fill(exchange, "f1", "partial", 3)
        expect(rpc(primary, partial), "OK partial PARTIAL 3 10 2")
        expect(rpc(primary, "SUBMIT s2 cancelled 10"), "OK cancelled OPEN 0 10 1")
        expect(rpc(primary, "CANCEL c2 cancelled"), "OK cancelled CANCELLED 0 10 2")
        expect(rpc(primary, "SUBMIT s3 rejected 1001"), "OK rejected REJECTED 0 1001 1")

        cluster.kill("backup")
        cluster.node("backup", exchange, role="backup", port=backup)
        cluster.kill("primary")
        cluster.node("primary", exchange, peer=backup, port=primary)
        for order_id in ("partial", "cancelled", "rejected"):
            command = f"GET {order_id}"
            expected = rpc(exchange, command)
            expect(rpc(primary, command), expected)
            expect(rpc(backup, command), expected)
        expect(rpc(primary, partial), "OK partial PARTIAL 3 10 2")
        final_fill = venue_fill(exchange, "f2", "partial", 7)
        expect(rpc(primary, final_fill), "OK partial FILLED 10 10 3")
        expect(rpc(backup, "GET partial"), rpc(exchange, "GET partial"))
        expect((cluster.directory / "primary.wal").read_bytes(),
               (cluster.directory / "backup.wal").read_bytes())


def percentile(samples, percentile_value):
    rank = math.ceil(len(samples) * percentile_value / 100)
    return sorted(samples)[rank - 1]


def steady_workload(binary, mode, orders, seed):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        backup = cluster.node("backup", exchange, role="backup") if mode != "wal_only" else None
        primary = cluster.node("primary", exchange, peer=backup,
                               mode=mode if backup else "sync")
        draws = random.Random(seed)
        latencies = []

        def measure(command, expected):
            before = time.perf_counter_ns()
            reply = rpc(primary, command)
            latencies.append((time.perf_counter_ns() - before) / 1000)
            expect(reply, expected)

        started = time.perf_counter()
        for idx in range(orders):
            order_id = f"o{idx}"
            quantity = 1001 if idx % 13 == 0 else draws.randint(8, 100)
            action = draws.choice(("fill", "cancel", "partial_cancel"))
            status = "REJECTED" if quantity > 1000 else "OPEN"
            measure(f"SUBMIT s{idx} {order_id} {quantity}",
                    f"OK {order_id} {status} 0 {quantity} 1")
            if status == "REJECTED":
                continue
            if action == "fill":
                report = venue_fill(exchange, f"f{idx}", order_id, quantity)
                measure(report, f"OK {order_id} FILLED {quantity} {quantity} 2")
            else:
                filled = quantity // 2 if action == "partial_cancel" else 0
                if filled:
                    report = venue_fill(exchange, f"f{idx}", order_id, filled)
                    measure(report, f"OK {order_id} PARTIAL {filled} {quantity} 2")
                seq = 3 if filled else 2
                measure(f"CANCEL c{idx} {order_id}",
                        f"OK {order_id} CANCELLED {filled} {quantity} {seq}")
        elapsed = time.perf_counter() - started

        if backup:
            ok(rpc(primary, "SYNC"))
        for idx in range(orders):
            command = f"GET o{idx}"
            expected = rpc(exchange, command)
            expect(rpc(primary, command), expected)
            if backup:
                expect(rpc(backup, command), expected)
        primary_wal = cluster.directory / "primary.wal"
        if backup:
            expect(primary_wal.read_bytes(), (cluster.directory / "backup.wal").read_bytes())
        return {
            "client_events": len(latencies),
            "p50_us": round(percentile(latencies, 50), 3),
            "p99_us": round(percentile(latencies, 99), 3),
            "client_events_per_second": round(len(latencies) / elapsed, 3),
            "orders_matching_venue": orders,
        }


def timing_summary(samples):
    return {
        "median": round(statistics.median(samples), 3),
        "min": min(samples),
        "max": max(samples),
    }


def benchmark(binary, orders, trials, fault_trials):
    modes = ("wal_only", "sync", "async")
    samples = {mode: [] for mode in modes}
    for trial in range(trials):
        # Rotate run order while using identical workloads within each trial.
        for mode in modes[trial % 3:] + modes[:trial % 3]:
            print(f"Steady-state trial {trial + 1}/{trials} ({mode})", file=sys.stderr, flush=True)
            samples[mode].append(steady_workload(binary, mode, orders, 421 + trial))
    fields = ("p50_us", "p99_us", "client_events_per_second")
    medians = {
        mode: {field: round(statistics.median(run[field] for run in runs), 3) for field in fields}
        for mode, runs in samples.items()
    }
    overhead = {
        mode: {
            field: round((medians[mode][field] / medians["wal_only"][field] - 1) * 100, 2)
            for field in fields
        }
        for mode in ("sync", "async")
    }
    recovery = {mode: [] for mode in modes}
    print(f"Recovery trials ({fault_trials} per mode)", file=sys.stderr, flush=True)
    for trial in range(fault_trials):
        for mode in modes[trial % 3:] + modes[:trial % 3]:
            result = ({"recovery_ms": local_recovery(binary)} if mode == "wal_only"
                      else replica_failover(binary, mode))
            recovery[mode].append(result)
    fault_summary = {}
    for mode, runs in recovery.items():
        fault_summary[mode] = {
            "recovery_ms": timing_summary([run["recovery_ms"] for run in runs]),
        }
        if mode != "wal_only":
            for field in ("acknowledged_orders_absent_before_retry", "rejoined_orders_matching_venue"):
                fault_summary[mode][field] = sum(run[field] for run in runs)
    return {
        "host": f"{platform.system()} {platform.release()} {platform.machine()}",
        "orders_per_trial": orders,
        "trials_per_mode": trials,
        "steady_trials": samples,
        "steady_medians": medians,
        "change_from_wal_only_percent": overhead,
        "fault_trials_per_mode": fault_trials,
        "fault_trials": recovery,
        "fault_summary": fault_summary,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["test", "benchmark"])
    parser.add_argument("--binary", default="build/oms", type=Path)
    parser.add_argument("--orders", default=500, type=int)
    parser.add_argument("--trials", default=3, type=int)
    parser.add_argument("--fault-trials", default=1, type=int)
    parser.add_argument("--output", type=Path, help="save the benchmark JSON")
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or min(args.orders, args.trials, args.fault_trials) < 1:
        parser.error("provide a built executable and positive workload sizes")
    if args.action == "test":
        for name, case in (
            ("WAL replay, exchange replay, lost replies, reports and corruption", local_recovery),
            ("Bulk and startup reconciliation continue past an order conflict",
             reconciliation_isolates_order_failure),
            ("Replication retries, divergence, standby replacement and promotion", replication_retry),
            ("Asynchronous catch-up after link restoration", async_catchup),
            ("Primary and backup restart from committed WALs", replicated_restart),
            ("Synchronous failover and rejoin", lambda exe: replica_failover(exe, "sync")),
            ("Asynchronous failover and rejoin", lambda exe: replica_failover(exe, "async")),
        ):
            case(binary)
            print(f"PASS {name}", flush=True)
    else:
        result = json.dumps(benchmark(binary, args.orders, args.trials, args.fault_trials),
                            indent=2) + "\n"
        if args.output:
            args.output.write_text(result)
        print(result, end="")


if __name__ == "__main__":
    main()
