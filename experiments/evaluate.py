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
import struct
import subprocess
import sys
import tempfile
import threading
import time
import zlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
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

    def reserve_port(self):
        port = new_port()
        while port in self.ports:
            port = new_port()
        self.ports.add(port)
        return port

    def start(self, name, component, *, port=None, wal=None, flags=()):
        if port is None:
            port = self.reserve_port()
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

    def node(self, name, exchange, *, role="primary", mode="sync", peer=None, extra_flags=(),
             **kwargs):
        flags = ["--exchange", endpoint(exchange), "--role", role, "--mode", mode]
        if peer is not None:
            flags += ["--peer", endpoint(peer)]
        return self.start(name, "node", flags=flags + list(extra_flags), **kwargs)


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
    """A controllable TCP link between two test endpoints."""

    daemon_threads = True

    def __init__(self, target, drop_success_for=None, observe_reply=None):
        self.target = target
        self.drop_success_for = drop_success_for
        self.observe_reply = observe_reply
        self.dropped_reply = None
        self.cut = threading.Event()
        self.drop_append_reply = threading.Event()
        self.stall_raft_appends = threading.Event()
        self.raft_append_stalled = threading.Event()
        self.blackhole = threading.Event()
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
        if self.server.blackhole.is_set():
            time.sleep(0.25)  # Longer than a peer RPC deadline, so the caller times out.
            return
        if frame.startswith(b"RAFT_APPEND ") and self.server.stall_raft_appends.is_set():
            self.server.raft_append_stalled.set()
            time.sleep(0.25)
            return
        try:
            command = frame.decode("ascii").rstrip("\n")
            reply = rpc(self.server.target, command, timeout=2)
            if self.server.observe_reply is not None:
                self.server.observe_reply(command, reply)
            if frame.startswith(b"APPEND ") and self.server.drop_append_reply.is_set():
                self.server.drop_append_reply.clear()
                return
            if command == self.server.drop_success_for and reply.startswith("OK "):
                self.server.dropped_reply = reply
                self.server.drop_success_for = None
                return
            self.wfile.write((reply + "\n").encode("ascii"))
        except OSError:
            pass


@contextmanager
def link_to(target, *, drop_success_for=None, observe_reply=None):
    with Link(target, drop_success_for, observe_reply) as link:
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
        data[16] ^= 1
        wal.write_bytes(data)
        process, log = cluster.launch("primary", "node", primary, wal,
                                      "--exchange", endpoint(exchange))
        expect(process.wait(timeout=5), 1)
        if "WAL checksum mismatch" not in log.read_text():
            raise AssertionError("a damaged complete WAL record was not diagnosed")
        return round(recovery_ms, 3)


def wal_header_integrity(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        wal = cluster.directory / "primary.wal"

        def frame(version, payload):
            header = struct.pack("<4sII", version, len(payload), zlib.crc32(payload))
            if version == b"OMS2":
                header += struct.pack("<I", zlib.crc32(header))
            return header + payload

        expect(rpc(exchange, "SUBMIT legacy old 10"), "OK R old 1 OPEN 0")
        legacy = frame(b"OMS1", b"S,legacy,old,10") + frame(b"OMS1", b"R,old,1,OPEN,0")
        wal.write_bytes(legacy)
        primary = cluster.node("primary", exchange)
        expect(rpc(primary, "GET old"), "OK old OPEN 0 10 1")
        expect(rpc(primary, "SUBMIT current new 7"), "OK new OPEN 0 7 1")
        cluster.kill("primary")
        complete = wal.read_bytes()
        expect(complete[:len(legacy) + 4], legacy + b"OMS2")

        wal.write_bytes(complete + frame(b"OMS2", b"S,interrupted,absent,1")[:-1])
        cluster.node("primary", exchange, port=primary)
        expect(rpc(primary, "GET new"), "OK new OPEN 0 7 1")
        expect(rpc(primary, "GET absent"), "ERR UNKNOWN_ORDER")
        cluster.kill("primary")
        expect(wal.read_bytes(), complete)

        offset = len(legacy) + len(frame(b"OMS2", b"S,current,new,7"))
        corrupt = bytearray(complete)
        corrupt[offset + 4] ^= 0x40
        for index, (contents, diagnostic) in enumerate((
            (corrupt, "WAL header checksum mismatch"),
            (legacy + frame(b"OMS1", b"S,interrupted,absent,1")[:-1], "ambiguous OMS1 WAL tail"),
        )):
            wal.write_bytes(contents)
            process, log = cluster.launch(f"damaged-{index}", "node", primary, wal,
                                          "--exchange", endpoint(exchange))
            expect(process.wait(timeout=5), 1)
            if diagnostic not in log.read_text():
                raise AssertionError(f"missing WAL diagnostic {diagnostic!r}")
            expect(wal.read_bytes(), bytes(contents))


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


RAFT_NAMES = ("alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india",
              "juliett")


def raft_addresses(cluster, size=3):
    return {name: (cluster.reserve_port(), cluster.reserve_port()) for name in RAFT_NAMES[:size]}


def raft_links(stack, addresses):
    return {
        (sender, receiver): stack.enter_context(link_to(internal))
        for sender in addresses for receiver, (_, internal) in addresses.items()
        if sender != receiver
    }


def start_raft_node(cluster, name, addresses, exchange, links=None, *, extra_flags=()):
    client, internal = addresses[name]
    peers = []
    for peer, (_, peer_internal) in addresses.items():
        if peer != name:
            port = links[name, peer].port if links is not None else peer_internal
            peers.append(f"{peer}@{endpoint(port)}")
    cluster.start(name, "node", port=client, flags=(
        "--exchange", endpoint(exchange), "--raft-id", name, "--raft-listen", endpoint(internal),
        "--raft-peers", ",".join(peers), *extra_flags,
    ))


def raft_leader(addresses, *, excluded=(), after_term=0, require_committed=True):
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        for name, (client, _) in addresses.items():
            if name in excluded:
                continue
            try:
                status = ok(rpc(client, "STATUS", timeout=0.4)).split()
            except OSError:
                continue
            if status[:3] != ["OK", "RAFT", "LEADER"] or int(status[3]) <= after_term:
                continue
            commit_ready = status[5] == status[6] and int(status[5]) > 0
            if status[4] == name and (commit_ready or not require_committed):
                return name, client, int(status[3])
        time.sleep(0.01)
    raise AssertionError("a Raft leader did not become available")


def raft_rpc_counts(port):
    success, name, total, empty = ok(rpc(port, "RAFT_STATS")).split()
    expect((success, name), ("OK", "RAFT_STATS"))
    return int(total), int(empty)


def wait_for_raft_commit(addresses, index):
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        states = [ok(rpc(client, "STATUS", timeout=0.4)).split()
                  for client, _ in addresses.values()]
        if all(int(status[5]) >= index for status in states):
            return
        time.sleep(0.01)
    raise AssertionError(f"not all Raft nodes committed index {index}")


def venue_recovery_scenario(binary):
    with lab(binary) as cluster, ExitStack() as stack:
        exchange = cluster.start("exchange", "exchange")
        venue_link = stack.enter_context(link_to(exchange))
        options = ("--venue-recovery", "on")
        backup = cluster.node("backup", venue_link.port, role="backup", extra_flags=options)
        replica_link = stack.enter_context(link_to(backup))
        primary = cluster.node("primary", venue_link.port, peer=replica_link.port, mode="async",
                               extra_flags=options)
        expect(rpc(primary, "READY"), "OK READY")
        replica_link.cut.set()
        expect(rpc(exchange, "DROP_NEXT SUBMIT"), "OK")
        expect(rpc(primary, "SUBMIT origin missing 10 ES BUY 100"), "ERR UNAVAILABLE")
        expect(rpc(backup, "GET missing"), "ERR UNKNOWN_ORDER")

        started = time.perf_counter()
        cluster.kill("primary")
        expect(venue_fill(exchange, "fill1", "missing", 4), "REPORT missing 2 PARTIAL 4")
        expect(venue_fill(exchange, "fill1", "missing", 4), "REPORT missing 2 PARTIAL 4")
        expect(rpc(exchange, "VENUE_HEAD"), "OK 3")
        expect(rpc(exchange, "OPEN_AT 0 2"), "OK 1 S,origin,missing,10,ES,BUY,100 R,missing,1,OPEN,0,venue-1,2")
        expect(rpc(exchange, "OPEN_AT 0 3"), "OK 1 S,origin,missing,10,ES,BUY,100 R,missing,2,PARTIAL,4,venue-1,3")
        venue_link.cut.set()
        expect(rpc(backup, "PROMOTE"), "OK PRIMARY")
        expect(rpc(backup, "SUBMIT probe blocked 1 ES BUY 100"), "ERR RECOVERY_PENDING")
        resumed = time.perf_counter()
        venue_link.cut.clear()
        expect(rpc(backup, "READY"), "OK READY")
        ready = time.perf_counter()

        expect(rpc(backup, "GET missing"), "OK missing PARTIAL 4 10 2")
        expect(rpc(backup, "RISK ES"), "OK RISK ES 4 6 0 10")
        expect(rpc(backup, "RECONCILE"), "OK 1")
        expect(rpc(backup, "RISK ES"), "OK RISK ES 4 6 0 10")
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 1 2")
        expect(rpc(exchange, "GET blocked"), "ERR UNKNOWN_ORDER")
        expect(rpc(backup, "SUBMIT resume fresh 1 ES SELL 100"), "OK fresh OPEN 0 1 1")
        return {
            "crash_to_safe_ms": round((ready - started) * 1000, 3),
            "venue_restored_to_safe_ms": round((ready - resumed) * 1000, 3),
        }


def gateway_fencing_and_risk(binary):
    with lab(binary) as cluster, ExitStack() as stack:
        exchange_options = ("--gateway-session", "desk")
        exchange = cluster.start("exchange", "exchange", flags=exchange_options)
        addresses = raft_addresses(cluster)
        links = raft_links(stack, addresses)
        risk_options = exchange_options + (
            "--risk-max-quantity", "10", "--risk-min-price", "90", "--risk-max-price", "110",
            "--risk-max-notional", "900", "--risk-max-exposure", "12",
        )
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange, links, extra_flags=risk_options)
        old_name, old, term = raft_leader(addresses)
        expect(rpc(old, "READY"), "OK READY")
        expect(rpc(exchange, "SUBMIT bypass nope 1 ES BUY 100"), "ERR GATEWAY_REQUIRED")
        for command, reason in (
            ("SUBMIT fields missing-fields 1", "RISK_REQUIRES_INSTRUMENT_SIDE_PRICE"),
            ("SUBMIT large over-qty 11 ES BUY 90", "RISK_QUANTITY"),
            ("SUBMIT price out-of-band 1 ES BUY 111", "RISK_PRICE"),
            ("SUBMIT notional too-expensive 10 ES BUY 100", "RISK_NOTIONAL"),
        ):
            expect(rpc(old, command), f"ERR {reason}")
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 0 0")
        expect(rpc(old, "SUBMIT s1 working 9 ES BUY 100"), "OK working OPEN 0 9 1")
        expect(rpc(old, "SUBMIT exposure too-much 4 ES SELL 100"), "ERR RISK_EXPOSURE")
        expect(venue_fill(exchange, "f1", "working", 4), "REPORT working 2 PARTIAL 4")
        expect(rpc(old, "REPORT working 2 PARTIAL 4"), "ERR USE_VENUE_REPORT_STREAM")
        expect(rpc(old, "RECONCILE"), "OK 1")
        expect(rpc(old, "RISK ES"), "OK RISK ES 4 5 0 9")
        expect(rpc(exchange, "DROP_NEXT CANCEL"), "OK")
        expect(rpc(old, "CANCEL c1 working"), "ERR UNAVAILABLE")
        expect(rpc(old, "GET working"), "OK working PENDING_CANCEL 4 9 2")
        expect(rpc(old, "RISK ES"), "OK RISK ES 4 5 0 9")
        expect(rpc(old, "RECONCILE"), "OK 1")
        expect(rpc(old, "RISK ES"), "OK RISK ES 4 0 0 4")
        expect(rpc(old, "SUBMIT s2 newworking 8 ES SELL 100"), "OK newworking OPEN 0 8 1")

        for members, link in links.items():
            if old_name in members:
                link.cut.set()
        _, leader, _ = raft_leader(addresses, excluded=(old_name,), after_term=term)
        expect(rpc(leader, "READY"), "OK READY")
        expect(ok(rpc(old, "STATUS")).split()[2], "LEADER")
        stale = f"FENCED desk {term} {old_name}"
        expect(rpc(exchange, f"{stale} SUBMIT delayed must-not-exist 1 NQ BUY 100"),
               "ERR STALE_GATEWAY")
        expect(rpc(exchange, f"{stale} CANCEL delayed-cancel newworking"), "ERR STALE_GATEWAY")
        cluster.kill("exchange")
        cluster.start("exchange", "exchange", port=exchange, flags=exchange_options)
        expect(rpc(exchange, f"{stale} SUBMIT late must-not-exist 1 NQ BUY 100"),
               "ERR STALE_GATEWAY")
        expect(rpc(leader, "SUBMIT active fresh 1 NQ BUY 100"), "OK fresh OPEN 0 1 1")
        expect(rpc(exchange, "GET newworking"), "OK newworking OPEN 0 8 1")
        expect(rpc(exchange, "GET must-not-exist"), "ERR UNKNOWN_ORDER")


def raft_venue_recovery_scenario(binary, observe=None):
    def emit(title, **fields):
        if observe is not None:
            observe(title, fields)

    with lab(binary) as cluster:
        options = ("--gateway-session", "desk")
        exchange = cluster.start("exchange", "exchange", flags=options)
        addresses = raft_addresses(cluster)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange, extra_flags=options)
        old_name, old, term = raft_leader(addresses)
        expect(rpc(old, "READY"), "OK READY")
        emit("Cluster ready", leader=old_name, term=term, trading="Ready")
        expect(rpc(exchange, "DROP_NEXT SUBMIT"), "OK")
        expect(rpc(old, "SUBMIT s1 trade 10 ES BUY 100"), "ERR UNAVAILABLE")
        expect(rpc(exchange, "GET trade"), "OK trade OPEN 0 10 1")

        emit("Exchange accepted order · acknowledgment lost", venue="OPEN", venue_filled=0, trading="Acknowledgment lost")

        started = time.perf_counter()
        cluster.kill(old_name)
        emit("Leader stopped", stopped=old_name, leader=None, trading="Unavailable")
        expect(venue_fill(exchange, "f1", "trade", 4), "REPORT trade 2 PARTIAL 4")
        emit("Exchange filled 4 units", venue="PARTIAL", venue_filled=4)
        new_name, leader, new_term = raft_leader(addresses, excluded=(old_name,), after_term=term,
                                   require_committed=False)
        elected = time.perf_counter()
        emit("Replacement elected", leader=new_name, term=new_term, trading="Recovering", election_ms=round((elected-started)*1000, 1))
        expect(rpc(leader, "READY"), "OK READY")
        ready = time.perf_counter()

        expect(rpc(leader, "GET trade"), "OK trade PARTIAL 4 10 2")
        expect(rpc(leader, "RISK ES"), "OK RISK ES 4 6 0 10")
        emit("Order and exposure verified", oms="PARTIAL", oms_filled=4, working=6, reserved=10, trading="Ready", ready_ms=round((ready-started)*1000, 1))
        expect(rpc(leader, "RECONCILE"), "OK 1")
        expect(rpc(leader, "RISK ES"), "OK RISK ES 4 6 0 10")
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 1 2")
        expect(rpc(leader, "SUBMIT s2 fresh 1 ES SELL 100"), "OK fresh OPEN 0 1 1")
        emit("First new order accepted", resumed=True)
        return {
            "crash_to_election_ms": round((elected - started) * 1000, 3),
            "crash_to_safe_ms": round((ready - started) * 1000, 3),
        }


def raft_failover(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange)
        old_name, old, term = raft_leader(addresses)
        expect(rpc(old, "SUBMIT s1 stable 12"), "OK stable OPEN 0 12 1")
        expect(rpc(exchange, "DROP_NEXT SUBMIT"), "OK")
        expect(rpc(old, "SUBMIT s2 pending 10"), "ERR UNAVAILABLE")
        expect(rpc(exchange, "GET pending"), "OK pending OPEN 0 10 1")

        started = time.perf_counter()
        cluster.kill(old_name)
        name, leader, _ = raft_leader(addresses, excluded=(old_name,), after_term=term)
        expect(rpc(leader, "GET stable"), "OK stable OPEN 0 12 1")
        expect(rpc(leader, "GET pending"), "OK pending OPEN 0 10 1")
        expect(rpc(leader, "SUBMIT s3 after 8"), "OK after OPEN 0 8 1")
        recovery_ms = (time.perf_counter() - started) * 1000
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 3 3")

        start_raft_node(cluster, old_name, addresses, exchange)
        wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))
        for node, (client, _) in addresses.items():
            for order in ("stable", "pending", "after"):
                expect(rpc(client, f"INSPECT {order}"), rpc(exchange, f"GET {order}"))
            if node != name:
                expect(rpc(client, "GET stable"), f"ERR NOT_LEADER {name}")
        return {
            "recovery_ms": round(recovery_ms, 3),
            "acknowledged_orders_absent_before_retry": 0,
            "rejoined_orders_matching_venue": 3,
        }


def raft_lost_client_reply(binary):
    for verb in ("SUBMIT", "CANCEL"):
        with lab(binary) as cluster:
            exchange = cluster.start("exchange", "exchange")
            addresses = raft_addresses(cluster)
            for name in addresses:
                start_raft_node(cluster, name, addresses, exchange)
            old_name, old, term = raft_leader(addresses)
            submit = "SUBMIT s1 trade 10"
            open_order = "OK trade OPEN 0 10 1"
            if verb == "SUBMIT":
                command, expected, exchange_requests = submit, open_order, 1
            else:
                expect(rpc(old, submit), open_order)
                fill = venue_fill(exchange, "f1", "trade", 4)
                expect(rpc(old, fill), "OK trade PARTIAL 4 10 2")
                command = "CANCEL c1 trade"
                expected = "OK trade CANCELLED 4 10 3"
                exchange_requests = 3

            with link_to(old, drop_success_for=command) as link:
                try:
                    rpc(link.port, command)
                except ConnectionError:
                    pass
                else:
                    raise AssertionError(f"the client received the supposedly dropped {verb} reply")
                cluster.kill(old_name)
                expect(link.dropped_reply, expected)

            _, leader, _ = raft_leader(addresses, excluded=(old_name,), after_term=term)
            index = int(ok(rpc(leader, "STATUS")).split()[5])
            expect(rpc(leader, command), expected)
            expect(rpc(leader, "GET trade"), expected)
            expect(int(ok(rpc(leader, "STATUS")).split()[5]), index)
            expect(rpc(exchange, "STATUS"), f"OK EXCHANGE 1 {exchange_requests}")
            expect(rpc(exchange, "GET trade"), expected)

            start_raft_node(cluster, old_name, addresses, exchange)
            wait_for_raft_commit(addresses, index)
            for client, _ in addresses.values():
                expect(rpc(client, "INSPECT trade"), expected)


def raft_idle_commit(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange)
        _, leader, _ = raft_leader(addresses)
        _, empty_before = raft_rpc_counts(leader)
        expected = "OK last OPEN 0 10 1"
        expect(rpc(leader, "SUBMIT submit-last last 10"), expected)
        index = int(ok(rpc(leader, "STATUS")).split()[5])

        # These diagnostic reads leave the Raft client path idle.
        wait_for_raft_commit(addresses, index)
        _, empty_after = raft_rpc_counts(leader)
        if empty_after <= empty_before:
            raise AssertionError("no heartbeat carried the final commit to the followers")
        for client, _ in addresses.values():
            expect(rpc(client, "INSPECT last"), expected)


def raft_partition(binary):
    with lab(binary) as cluster, ExitStack() as stack:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster)
        links = raft_links(stack, addresses)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange, links)
        old_name, old, term = raft_leader(addresses)
        expect(rpc(old, "SUBMIT s1 stable 12"), "OK stable OPEN 0 12 1")
        before_reads = ok(rpc(old, "STATUS")).split()[-1]
        for _ in range(3):
            expect(rpc(old, "GET stable"), "OK stable OPEN 0 12 1")
        expect(ok(rpc(old, "STATUS")).split()[-1], before_reads)
        for members, link in links.items():
            if old_name in members:
                link.cut.set()
        expect(rpc(old, "GET stable"), "ERR RAFT_NO_QUORUM")
        expect(ok(rpc(old, "STATUS")).split()[-1], before_reads)
        expect(rpc(old, "SUBMIT isolated absent 11"), "ERR RAFT_NO_QUORUM")
        isolated_status = ok(rpc(old, "STATUS")).split()
        if int(isolated_status[6]) <= int(isolated_status[5]):
            raise AssertionError("the isolated leader did not retain an uncommitted suffix")
        expect(rpc(exchange, "GET absent"), "ERR UNKNOWN_ORDER")

        name, leader, _ = raft_leader(addresses, excluded=(old_name,), after_term=term)
        expect(rpc(leader, "SUBMIT s2 safe 7"), "OK safe OPEN 0 7 1")
        for link in links.values():
            link.cut.clear()
        wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))
        expect(rpc(old, "GET safe"), f"ERR NOT_LEADER {name}")
        expect(rpc(old, "INSPECT absent"), "ERR UNKNOWN_ORDER")
        expect(rpc(old, "INSPECT safe"), "OK safe OPEN 0 7 1")

        for member in addresses:
            cluster.kill(member)
        for member in addresses:
            start_raft_node(cluster, member, addresses, exchange, links)
        _, leader, _ = raft_leader(addresses, after_term=term)
        expect(rpc(leader, "GET stable"), "OK stable OPEN 0 12 1")
        expect(rpc(leader, "GET safe"), "OK safe OPEN 0 7 1")
        expect(rpc(leader, "GET absent"), "ERR UNKNOWN_ORDER")


def raft_cluster_sizes(binary):
    for size in (4, 5, 7):
        with lab(binary) as cluster:
            exchange = cluster.start("exchange", "exchange")
            addresses = raft_addresses(cluster, size)
            for member in addresses:
                start_raft_node(cluster, member, addresses, exchange)
            old_name, old, term = raft_leader(addresses)
            expect(rpc(old, "SUBMIT s1 stable 12"), "OK stable OPEN 0 12 1")
            cluster.kill(old_name)
            name, leader, _ = raft_leader(addresses, excluded=(old_name,), after_term=term)
            expect(rpc(leader, "GET stable"), "OK stable OPEN 0 12 1")
            start_raft_node(cluster, old_name, addresses, exchange)
            wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))

            minority = (size - 1) // 2
            followers = [member for member in addresses if member != name]
            for member in followers[:minority]:
                cluster.kill(member)
            expect(rpc(leader, "SUBMIT s2 minority 7"), "OK minority OPEN 0 7 1")
            # One more failure leaves the leader short of a majority.
            last = followers[minority]
            cluster.kill(last)
            expect(rpc(leader, "GET stable"), "ERR RAFT_NO_QUORUM")
            expect(rpc(leader, "SUBMIT s3 blocked 5"), "ERR RAFT_NO_QUORUM")
            expect(rpc(exchange, "GET blocked"), "ERR UNKNOWN_ORDER")
            start_raft_node(cluster, last, addresses, exchange)
            _, leader, _ = raft_leader(addresses, excluded=followers[:minority])
            expect(rpc(leader, "SUBMIT s3 blocked 5"), "OK blocked OPEN 0 5 1")


def raft_minority_partition(binary):
    with lab(binary) as cluster, ExitStack() as stack:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster, 5)
        links = raft_links(stack, addresses)
        for member in addresses:
            start_raft_node(cluster, member, addresses, exchange, links)
        old_name, old, term = raft_leader(addresses)
        expect(rpc(old, "SUBMIT s1 stable 12"), "OK stable OPEN 0 12 1")
        wait_for_raft_commit(addresses, int(ok(rpc(old, "STATUS")).split()[5]))

        # The old leader keeps one follower: two of five nodes.
        side = {old_name, next(member for member in addresses if member != old_name)}
        for (sender, receiver), link in links.items():
            if (sender in side) != (receiver in side):
                link.cut.set()
        expect(rpc(old, "GET stable"), "ERR RAFT_NO_QUORUM")
        expect(rpc(old, "SUBMIT isolated absent 11"), "ERR RAFT_NO_QUORUM")
        expect(rpc(exchange, "GET absent"), "ERR UNKNOWN_ORDER")
        _, leader, _ = raft_leader(addresses, excluded=side, after_term=term)
        expect(rpc(leader, "SUBMIT s2 safe 7"), "OK safe OPEN 0 7 1")

        for link in links.values():
            link.cut.clear()
        wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))
        for client, _ in addresses.values():
            expect(rpc(client, "INSPECT safe"), "OK safe OPEN 0 7 1")
            expect(rpc(client, "INSPECT absent"), "ERR UNKNOWN_ORDER")


def raft_election_with_unreachable_members(binary):
    with lab(binary) as cluster, ExitStack() as stack:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster, 9)
        links = raft_links(stack, addresses)
        for member in addresses:
            start_raft_node(cluster, member, addresses, exchange, links)
        old_name, old, term = raft_leader(addresses)
        expect(rpc(old, "SUBMIT s1 stable 12"), "OK stable OPEN 0 12 1")
        wait_for_raft_commit(addresses, int(ok(rpc(old, "STATUS")).split()[5]))

        # Traffic with these members times out. Without the old leader, exactly a majority remains.
        silent = [member for member in addresses if member != old_name][:3]
        for members, link in links.items():
            if set(members) & set(silent):
                link.blackhole.set()
        cluster.kill(old_name)
        _, leader, _ = raft_leader(addresses, excluded=(old_name, *silent), after_term=term)
        expect(rpc(leader, "SUBMIT s2 quorum 7"), "OK quorum OPEN 0 7 1")
        expect(rpc(leader, "GET stable"), "OK stable OPEN 0 12 1")


def raft_pre_vote(binary):
    with lab(binary) as cluster, ExitStack() as stack:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster)
        links = raft_links(stack, addresses)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange, links)
        name, leader, term = raft_leader(addresses)
        expect(rpc(leader, "SUBMIT s1 stable 12"), "OK stable OPEN 0 12 1")
        wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))
        isolated = next(node for node in addresses if node != name)
        for members, link in links.items():
            if isolated in members:
                link.cut.set()

        # The isolated follower has time to attempt multiple campaigns.
        time.sleep(1.2)
        state = ok(rpc(addresses[isolated][0], "STATUS")).split()
        expect(state[2:4], ["FOLLOWER", str(term)])
        expect(rpc(leader, "SUBMIT s2 during 7"), "OK during OPEN 0 7 1")
        index = int(ok(rpc(leader, "STATUS")).split()[5])
        for link in links.values():
            link.cut.clear()
        wait_for_raft_commit(addresses, index)
        expect(raft_leader(addresses), (name, leader, term))
        expect(rpc(addresses[isolated][0], "INSPECT during"), "OK during OPEN 0 7 1")


def raft_slow_follower_trial(binary, orders):
    with lab(binary) as cluster, ExitStack() as stack:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster)
        links = raft_links(stack, addresses)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange, links)
        name, leader, _ = raft_leader(addresses)
        expect(rpc(leader, "SUBMIT warm stable 12"), "OK stable OPEN 0 12 1")
        wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))

        slow = min(member for member in addresses if member != name)
        # Hold the majority constant across versions while we measure replication.
        for (sender, _), outgoing in links.items():
            if sender == slow:
                outgoing.cut.set()
        link = links[name, slow]
        link.stall_raft_appends.set()
        if not link.raft_append_stalled.wait(timeout=2):
            raise AssertionError("the slow follower did not receive a heartbeat")
        latencies = []
        for idx in range(orders):
            before = time.perf_counter_ns()
            response = rpc(leader, f"SUBMIT s{idx} o{idx} 10")
            latencies.append((time.perf_counter_ns() - before) / 1_000_000)
            expect(response, f"OK o{idx} OPEN 0 10 1")

        order = f"o{orders - 1}"
        healthy = {member: ports for member, ports in addresses.items() if member != slow}
        wait_for_raft_commit(healthy, int(ok(rpc(leader, "STATUS")).split()[5]))
        for client, _ in healthy.values():
            expect(rpc(client, f"INSPECT {order}"), rpc(exchange, f"GET {order}"))
        expect(rpc(addresses[slow][0], f"INSPECT {order}"), "ERR UNKNOWN_ORDER")
        return {
            "p50_ms": round(percentile(latencies, 50), 3),
            "p99_ms": round(percentile(latencies, 99), 3),
        }


def raft_parallel_replication(binary):
    # A synchronous request to the stalled follower would take its 90 ms deadline.
    trial = raft_slow_follower_trial(binary, 3)
    if trial["p50_ms"] >= 90:
        raise AssertionError(f"a healthy majority waited for the stalled follower: {trial}")


def raft_durable_vote(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        addresses = raft_addresses(cluster)
        _, internal = addresses["alpha"]
        start_raft_node(cluster, "alpha", addresses, exchange)
        expect(rpc(internal, "RAFT_VOTE 40 bravo 0 0"), "OK 40 1")
        cluster.kill("alpha")
        start_raft_node(cluster, "alpha", addresses, exchange)
        response = ok(rpc(internal, "RAFT_VOTE 40 charlie 0 0")).split()
        if int(response[1]) < 40 or response[2] != "0":
            raise AssertionError("a Raft node granted a second vote in a persisted term")


def percentile(samples, percentile_value):
    rank = math.ceil(len(samples) * percentile_value / 100)
    return sorted(samples)[rank - 1]


def steady_workload(binary, mode, orders, seed, *, measure_raft_rpcs=False):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        backup = None
        addresses = None
        if mode == "raft":
            addresses = raft_addresses(cluster)
            for name in addresses:
                start_raft_node(cluster, name, addresses, exchange)
            _, primary, _ = raft_leader(addresses)
            expect(rpc(primary, "RECONCILE"), "OK 0")
        else:
            if mode != "wal_only":
                backup = cluster.node("backup", exchange, role="backup")
            primary = cluster.node("primary", exchange, peer=backup,
                                   mode=mode if backup else "sync")
        draws = random.Random(seed)
        latencies = []

        def measure(command, expected):
            before = time.perf_counter_ns()
            reply = rpc(primary, command)
            latencies.append((time.perf_counter_ns() - before) / 1000)
            expect(reply, expected)

        append_before, empty_before = raft_rpc_counts(primary) if measure_raft_rpcs else (0, 0)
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
        append_after, empty_after = raft_rpc_counts(primary) if measure_raft_rpcs else (0, 0)

        if backup:
            ok(rpc(primary, "SYNC"))
        if addresses:
            wait_for_raft_commit(addresses, int(ok(rpc(primary, "STATUS")).split()[5]))
        for idx in range(orders):
            command = f"GET o{idx}"
            expected = rpc(exchange, command)
            if addresses:
                for client, _ in addresses.values():
                    expect(rpc(client, f"INSPECT o{idx}"), expected)
            else:
                expect(rpc(primary, command), expected)
                if backup:
                    expect(rpc(backup, command), expected)
        primary_wal = cluster.directory / "primary.wal"
        if backup:
            expect(primary_wal.read_bytes(), (cluster.directory / "backup.wal").read_bytes())
        result = {
            "client_events": len(latencies),
            "p50_us": round(percentile(latencies, 50), 3),
            "p99_us": round(percentile(latencies, 99), 3),
            "client_events_per_second": round(len(latencies) / elapsed, 3),
            "orders_matching_venue": orders,
        }
        if measure_raft_rpcs:
            result["append_rpcs_per_order"] = round((append_after - append_before) / orders, 3)
            result["empty_append_rpcs_per_order"] = round((empty_after - empty_before) / orders, 3)
        return result


def timing_summary(samples):
    return {
        "median": round(statistics.median(samples), 3),
        "min": min(samples),
        "max": max(samples),
    }


def venue_load_trial(binary, offered_rate, orders):
    with lab(binary) as cluster, ThreadPoolExecutor(max_workers=32) as workers:
        flags = ("--gateway-session", "load")
        exchange = cluster.start("exchange", "exchange", flags=flags)
        addresses = raft_addresses(cluster)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange,
                            extra_flags=flags + ("--risk-max-exposure", str(orders)))
        _, leader, _ = raft_leader(addresses)
        expect(rpc(leader, "READY"), "OK READY")

        pending = 0
        max_pending = 0
        queue_lock = threading.Lock()

        def submit(idx, scheduled, enqueued):
            nonlocal pending
            with queue_lock:
                pending -= 1
            sent = time.perf_counter_ns()
            try:
                reply = rpc(leader, f"PROFILE SUBMIT s{idx} o{idx} 1 ES BUY 100", timeout=5)
            except TimeoutError:
                return "TIMEOUT", {}
            except OSError:
                return "TRANSPORT_ERROR", {}
            received = time.perf_counter_ns()
            if reply.startswith("ERR "):
                return reply, {}

            result, separator, stamps = reply.partition(" TRACE ")
            expect(separator, " TRACE ")
            expect(result, f"OK o{idx} OPEN 0 1 1")
            intent_begin, committed, venue_sent, venue_reply, report, service = map(int, stamps.split())
            if not 0 < intent_begin <= committed <= venue_sent <= venue_reply <= report <= service:
                raise AssertionError(f"invalid processing trace {stamps}")
            stages = {
                "scheduled_to_reply": received - scheduled,
                "scheduler_lateness": enqueued - scheduled,
                "driver_queue": sent - enqueued,
                "transport_and_server_queue": max(0, received - sent - service),
                "server_processing": service,
                "before_intent": intent_begin,
                "durable_intent": committed - intent_begin,
                "venue_rpc": venue_reply - venue_sent,
                "durable_report": report - venue_reply,
            }
            return "SUCCESS", {name: value / 1_000_000 for name, value in stages.items()}

        futures = []
        started = time.perf_counter_ns()
        for idx in range(orders):
            scheduled = started + idx * 1_000_000_000 // offered_rate
            remaining = scheduled - time.perf_counter_ns()
            if remaining > 0:
                time.sleep(remaining / 1_000_000_000)
            enqueued = time.perf_counter_ns()
            with queue_lock:
                pending += 1
                max_pending = max(max_pending, pending)
            futures.append(workers.submit(submit, idx, scheduled, enqueued))
        outcomes = {}
        samples = {}
        for future in futures:
            outcome, stages = future.result()
            outcomes[outcome] = outcomes.get(outcome, 0) + 1
            for stage, value in stages.items():
                samples.setdefault(stage, []).append(value)
        elapsed = (time.perf_counter_ns() - started) / 1_000_000_000
        venue_orders = int(ok(rpc(exchange, "STATUS")).split()[2])
        succeeded = outcomes.get("SUCCESS", 0)
        if venue_orders < succeeded or venue_orders > orders:
            raise AssertionError("exchange order count conflicts with load results")
        return {
            "offered_orders_per_second": offered_rate,
            "completed_orders_per_second": round(succeeded / elapsed, 3),
            "max_driver_queue": max_pending,
            "outcomes": outcomes,
            "venue_orders": venue_orders,
            "latency_ms": {
                stage: {
                    "p50": round(percentile(values, 50), 3),
                    "p99": round(percentile(values, 99), 3),
                }
                for stage, values in samples.items()
            },
        }


def venue_benchmark(binary, rates, orders, recovery_trials):
    recovery = [venue_recovery_scenario(binary) for _ in range(recovery_trials)]
    raft_recovery = [raft_venue_recovery_scenario(binary) for _ in range(recovery_trials)]
    loads = []
    for rate in rates:
        print(f"Venue load trial at {rate} orders/s", file=sys.stderr, flush=True)
        loads.append(venue_load_trial(binary, rate, orders))
    return {
        "host": f"{platform.system()} {platform.release()} {platform.machine()}",
        "orders_per_rate": orders,
        "load_trials": loads,
        "venue_recovery_trials": recovery,
        "venue_recovery_summary": {
            field: timing_summary([trial[field] for trial in recovery])
            for field in ("crash_to_safe_ms", "venue_restored_to_safe_ms")
        },
        "raft_venue_recovery_trials": raft_recovery,
        "raft_venue_recovery_summary": {
            field: timing_summary([trial[field] for trial in raft_recovery])
            for field in ("crash_to_election_ms", "crash_to_safe_ms")
        },
    }


def failover_load_commands(events, phase):
    # Each fill and cancel has its own pre-existing order, so workers can run concurrently.
    updates = {}
    for index in range(10):
        order = f"seed-{phase * 10 + index}"
        command = "FILL" if index % 2 == 0 else "CANCEL"
        quantity = " 4" if command == "FILL" else ""
        updates[(index + 1) * events // 11] = f"{command} update-{order} {order}{quantity}"
    return [updates.get(index, f"SUBMIT load-{phase}-{index} load-{phase}-{index} 10 ES BUY 100")
            for index in range(events)]


def wait_for_arrival(scheduled_ns):
    remaining = scheduled_ns - time.perf_counter_ns()
    if remaining > 0:
        time.sleep(remaining / 1_000_000_000)


def venue_working_count(exchange, watermark):
    cursor = 0
    count = 0
    while cursor < watermark:
        page = ok(rpc(exchange, f"OPEN_AT {cursor} {watermark}")).split()
        if page == ["OK", "NONE"]:
            break
        next_cursor = int(page[1])
        if not cursor < next_cursor <= watermark:
            raise AssertionError(f"invalid open-order cursor {page}")
        cursor = next_cursor
        count += 1
    return count


def venue_snapshot_pages(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange")
        for index in range(34):
            # Exercise a full page with maximum-length client identifiers.
            order = f"{index:064d}"
            request = f"s{order[1:]}"
            ok(rpc(exchange, f"SUBMIT {request} {order} 10 {'E' * 64} BUY 100"))
        watermark = int(ok(rpc(exchange, "VENUE_HEAD")).split()[1])
        for index in (0, 32):
            venue_fill(exchange, f"fill-{index}", f"{index:064d}", 10)
        head = int(ok(rpc(exchange, "VENUE_HEAD")).split()[1])

        def snapshot(through, page_size):
            cursor = 0
            records = []
            while cursor < through:
                command = (f"OPEN_AT {cursor} {through}" if page_size == 1 else
                           f"OPEN_PAGE {cursor} {through} {page_size}")
                page = ok(rpc(exchange, command)).split()[1:]
                if page == ["NONE"]:
                    page = []
                records.extend(page)
                if len(page) < 3 * page_size:
                    break
                cursor = int(page[-3])
            return records

        for through, count in ((watermark, 34), (head, 32)):
            legacy = snapshot(through, 1)
            expect(len(legacy), 3 * count)
            expect(snapshot(through, 32), legacy)
        expect(rpc(exchange, f"OPEN_PAGE 0 {head} 33"), "ERR BAD_SNAPSHOT_PAGE_SIZE")


def audit_failover_orders(exchange, leader, commands, *, require_all=False):
    instruments = {}
    order_count = 0
    for command in commands:
        action, _, order, *arguments = command.split()
        if action != "SUBMIT":
            continue
        _, instrument, side, _ = arguments
        exposure = instruments.setdefault(instrument, [0, 0, 0])
        venue = rpc(exchange, f"GET {order}")
        expect(rpc(leader, f"GET {order}"), venue)
        if venue == "ERR UNKNOWN_ORDER" and not require_all:
            continue
        _, _, state, filled, quantity, _ = ok(venue).split()
        order_count += 1
        filled, quantity = int(filled), int(quantity)
        exposure[0] += filled if side == "BUY" else -filled
        if state in ("OPEN", "PARTIAL"):
            exposure[1 if side == "BUY" else 2] += quantity - filled
    for instrument, (net, buy, sell) in instruments.items():
        expect(rpc(leader, f"RISK {instrument}"),
               f"OK RISK {instrument} {net} {buy} {sell} {abs(net) + buy + sell}")
    expect(int(ok(rpc(exchange, "STATUS")).split()[2]), order_count)
    return order_count


def expect_failover_update(port, command):
    action, _, order, *_ = command.split()
    state, filled, sequence = {
        "SUBMIT": ("OPEN", 0, 1),
        "FILL": ("PARTIAL", 4, 2),
        "CANCEL": ("CANCELLED", 0, 2),
    }[action]
    expect(rpc(port, f"GET {order}"), f"OK {order} {state} {filled} 10 {sequence}")


def raft_failover_load_trial(binary, offered_rate, working_orders, events):
    before = failover_load_commands(events, phase=0)
    after = failover_load_commands(events, phase=1)
    seed = [f"SUBMIT seed-{index} seed-{index} 10 ES {('BUY', 'SELL')[index % 2]} 100"
            for index in range(working_orders)]
    outage_fills = [f"FILL outage-{index} seed-{index} 4" for index in range(20, 25)]
    probe = "SUBMIT resume resume 1 PROBE BUY 100"
    flags = ("--gateway-session", "failover-load")
    with lab(binary) as cluster, ThreadPoolExecutor(max_workers=32) as workers:
        exchange = cluster.start("exchange", "exchange", flags=flags)
        addresses = raft_addresses(cluster)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange, extra_flags=flags + (
                "--risk-max-exposure", str(10 * (working_orders + 2 * events)),
            ))
        old_name, old_leader, old_term = raft_leader(addresses)
        expect(rpc(old_leader, "READY"), "OK READY")
        for command in seed:
            ok(rpc(old_leader, command))

        dispatch_lock = threading.Lock()
        fill_lock = threading.Lock()
        crashed = threading.Event()
        pending = 0
        peak_pending = 0

        def dispatch_old(command):
            nonlocal pending
            with dispatch_lock:
                pending -= 1
                if crashed.is_set():
                    return "DEFERRED"
            if command.startswith("FILL "):
                with fill_lock:
                    if crashed.is_set():
                        return "DEFERRED"
                    ok(rpc(exchange, command))
                return "SUCCESS"
            try:
                reply = rpc(old_leader, command, timeout=2)
            except OSError:
                return "TRANSPORT_ERROR"
            if reply in ("ERR UNAVAILABLE", "ERR RAFT_NO_QUORUM"):
                return reply.removeprefix("ERR ")
            ok(reply)
            return "SUCCESS"

        start = time.perf_counter_ns()
        futures = []
        for index, command in enumerate(before):
            wait_for_arrival(start + index * 1_000_000_000 // offered_rate)
            with dispatch_lock:
                pending += 1
                peak_pending = max(peak_pending, pending)
            futures.append(workers.submit(dispatch_old, command))

        wait_for_arrival(start + events * 1_000_000_000 // offered_rate)
        with fill_lock:
            with dispatch_lock:
                pending_at_crash = pending
                crash = time.perf_counter_ns()
                crashed.set()
            cluster.kill(old_name)
        crash_watermark = int(ok(rpc(exchange, "VENUE_HEAD")).split()[1])

        def observe_election():
            _, leader_port, _ = raft_leader(addresses, excluded=(old_name,), after_term=old_term,
                                            require_committed=False)
            return leader_port, time.perf_counter_ns()

        # Election polling runs while fills are applied. Client writes stay queued until the audit.
        with ThreadPoolExecutor(max_workers=1) as observer:
            election = observer.submit(observe_election)
            for command in outage_fills:
                _, _, order, _ = command.split()
                expect(rpc(exchange, command), f"OK R {order} 2 PARTIAL 4")
            outage_watermark = int(ok(rpc(exchange, "VENUE_HEAD")).split()[1])
            leader, elected = election.result()

        expect(rpc(leader, "READY"), "OK READY")
        ready = time.perf_counter_ns()
        # READY can finish committed intents at the venue as well as replay existing reports.
        recovery_watermark = int(ok(rpc(exchange, "VENUE_HEAD")).split()[1])
        expect(rpc(leader, probe), "OK resume OPEN 0 1 1")
        resumed = time.perf_counter_ns()

        initial_outcomes = [future.result() for future in futures]
        # The probe adds one submission and its report. The audited book must otherwise
        # represent the venue state that was available when the leader answered READY.
        expect(rpc(exchange, "VENUE_HEAD"), f"OK {recovery_watermark + 2}")
        audited_count = audit_failover_orders(exchange, leader, seed + before + [probe])
        for command in outage_fills:
            expect_failover_update(leader, command)
        for command, outcome in zip(before, initial_outcomes):
            if outcome == "SUCCESS":
                expect_failover_update(leader, command)
        working_at_crash = venue_working_count(exchange, crash_watermark)

        def send(command):
            port = exchange if command.startswith("FILL ") else leader
            return ok(rpc(port, command, timeout=10))

        # Always replay one known successful request as an explicit idempotency check.
        send(seed[0])
        retries = [workers.submit(send, command) for command, outcome in zip(before, initial_outcomes)
                   if outcome != "SUCCESS"]
        post_crash_start = start + events * 1_000_000_000 // offered_rate
        queued_while_unavailable = 0
        for index, command in enumerate(after):
            scheduled = post_crash_start + index * 1_000_000_000 // offered_rate
            queued_while_unavailable += scheduled < ready
            wait_for_arrival(scheduled)
            retries.append(workers.submit(send, command))
        for future in retries:
            future.result()
        expect(rpc(leader, "READY"), "OK READY")
        final_commands = seed + before + outage_fills + [probe] + after
        expected_orders = sum(command.startswith("SUBMIT ") for command in final_commands)
        expect(audit_failover_orders(exchange, leader, final_commands, require_all=True),
               expected_orders)
        # One venue receipt per unique command. Replays must not add a receipt or a fill.
        expect(rpc(exchange, "STATUS"), f"OK EXCHANGE {expected_orders} {len(final_commands)}")
        for command in before + outage_fills + after:
            expect_failover_update(exchange, command)

        return {
            "working_orders_at_crash": working_at_crash,
            "max_precrash_driver_queue": peak_pending,
            "precrash_driver_queue_at_kill": pending_at_crash,
            "scheduled_arrivals_before_ready": queued_while_unavailable,
            "initial_outcomes": dict(Counter(initial_outcomes)),
            "venue_events_added_during_recovery": recovery_watermark - outage_watermark,
            "orders_audited_at_recovery": audited_count,
            "orders_audited_after_retries": expected_orders,
            "crash_to_election_ms": round((elected - crash) / 1_000_000, 3),
            "crash_to_ready_ms": round((ready - crash) / 1_000_000, 3),
            "crash_to_first_new_order_ms": round((resumed - crash) / 1_000_000, 3),
            "election_to_ready_ms": round((ready - elected) / 1_000_000, 3),
        }


def raft_failover_load_benchmark(binary, rates, working_orders, events, trials):
    conditions = []
    for size in working_orders:
        for rate in rates:
            print(f"Raft failover with {size} seeded orders at {rate} events/s", file=sys.stderr,
                  flush=True)
            results = [raft_failover_load_trial(binary, rate, size, events) for _ in range(trials)]
            conditions.append({
                "seeded_working_orders": size,
                "offered_events_per_second": rate,
                "trials": results,
                "summary": {field: timing_summary([trial[field] for trial in results]) for field in (
                    "crash_to_election_ms", "crash_to_ready_ms", "crash_to_first_new_order_ms",
                    "election_to_ready_ms", "working_orders_at_crash", "max_precrash_driver_queue",
                    "precrash_driver_queue_at_kill",
                )},
            })
    return {
        "host": f"{platform.system()} {platform.release()} {platform.machine()}",
        "events_per_phase": events,
        "trials_per_condition": trials,
        "conditions": conditions,
    }


def raft_slow_follower_benchmark(binary, orders, trials):
    samples = [raft_slow_follower_trial(binary, orders) for _ in range(trials)]
    return {
        "host": f"{platform.system()} {platform.release()} {platform.machine()}",
        "orders_per_trial": orders,
        "trials": samples,
        "median_p50_ms": timing_summary([run["p50_ms"] for run in samples])["median"],
        "median_p99_ms": timing_summary([run["p99_ms"] for run in samples])["median"],
    }


def raft_commit_benchmark(baseline, binary, orders, trials):
    binaries = {"immediate": baseline, "coalesced": binary}
    samples = {mode: [] for mode in binaries}
    for trial in range(trials):
        modes = tuple(binaries) if trial % 2 == 0 else tuple(reversed(binaries))
        for mode in modes:
            print(f"Raft commit trial {trial + 1}/{trials} ({mode})", file=sys.stderr, flush=True)
            samples[mode].append(
                steady_workload(binaries[mode], "raft", orders, 421 + trial, measure_raft_rpcs=True)
            )
    fields = ("append_rpcs_per_order", "empty_append_rpcs_per_order", "p50_us", "p99_us",
              "client_events_per_second")
    medians = {
        mode: {field: round(statistics.median(run[field] for run in runs), 3) for field in fields}
        for mode, runs in samples.items()
    }
    immediate = medians["immediate"]
    coalesced = medians["coalesced"]
    return {
        "host": f"{platform.system()} {platform.release()} {platform.machine()}",
        "orders_per_trial": orders,
        "trials": samples,
        "medians": medians,
        "change_percent": {
            field: round(100 * (coalesced[field] / immediate[field] - 1), 2)
            if immediate[field] else None
            for field in fields
        },
    }


def benchmark(binary, orders, trials, fault_trials, include_raft=False):
    modes = ("wal_only", "sync", "async")
    if include_raft:
        modes += ("raft",)
    replicated_modes = modes[1:]
    samples = {mode: [] for mode in modes}
    for trial in range(trials):
        # Rotate run order while using identical workloads within each trial.
        start = trial % len(modes)
        for mode in modes[start:] + modes[:start]:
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
        for mode in replicated_modes
    }
    recovery = {mode: [] for mode in modes}
    print(f"Recovery trials ({fault_trials} per mode)", file=sys.stderr, flush=True)
    for trial in range(fault_trials):
        start = trial % len(modes)
        for mode in modes[start:] + modes[:start]:
            if mode == "wal_only":
                result = {"recovery_ms": local_recovery(binary)}
            elif mode == "raft":
                result = raft_failover(binary)
            else:
                result = replica_failover(binary, mode)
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
    parser.add_argument("action", choices=[
        "test", "benchmark", "raft-slow-follower", "raft-commit", "venue-load", "raft-failover-load",
    ])
    parser.add_argument("--binary", default="build/oms", type=Path)
    parser.add_argument("--orders", default=500, type=int,
                        help="workload size (events per phase for raft-failover-load)")
    parser.add_argument("--trials", default=3, type=int)
    parser.add_argument("--fault-trials", default=1, type=int)
    parser.add_argument("--include-raft", action="store_true")
    parser.add_argument("--baseline-binary", type=Path, help="baseline executable for raft-commit")
    parser.add_argument("--rates", help="comma-separated offered rates for the load benchmarks")
    parser.add_argument("--working-orders", default="25,250",
                        help="comma-separated seeded working-order counts for raft-failover-load")
    parser.add_argument("--output", type=Path, help="save the benchmark JSON")
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or min(args.orders, args.trials, args.fault_trials) < 1:
        parser.error("provide a built executable and positive workload sizes")
    if args.action == "test":
        for name, case in (
            ("WAL replay, exchange replay, lost replies, reports and corruption", local_recovery),
            ("WAL header checksum, truncated payload and OMS1 compatibility", wal_header_integrity),
            ("Bulk and startup reconciliation continue past an order conflict",
             reconciliation_isolates_order_failure),
            ("Replication retries, divergence, standby replacement and promotion", replication_retry),
            ("Asynchronous catch-up after link restoration", async_catchup),
            ("Primary and backup restart from committed WALs", replicated_restart),
            ("Synchronous failover and rejoin", lambda exe: replica_failover(exe, "sync")),
            ("Asynchronous failover and rejoin", lambda exe: replica_failover(exe, "async")),
            ("Raft durable term and vote", raft_durable_vote),
            ("Raft automatic leader failover and rejoin", raft_failover),
            ("Raft retries SUBMIT and CANCEL after successful client replies are lost",
             raft_lost_client_reply),
            ("Raft heartbeats publish the final commit while clients are idle", raft_idle_commit),
            ("Raft quorum reads, partition, suffix replacement and full restart", raft_partition),
            ("Raft pre-vote keeps the leader when an isolated follower rejoins", raft_pre_vote),
            ("Raft healthy quorum progresses with a stalled follower", raft_parallel_replication),
            ("Raft clusters of 4, 5 and 7 nodes tolerate exactly a minority of failures",
             raft_cluster_sizes),
            ("Raft five-node leader with one follower cannot commit during a partition",
             raft_minority_partition),
            ("Raft nine-node election completes while three members are unreachable",
             raft_election_with_unreachable_members),
            ("Venue replay recovers missing partially filled orders before new trading", venue_recovery_scenario),
            ("Batched venue snapshots match single-row snapshots at fixed watermarks", venue_snapshot_pages),
            ("Gateway fencing survives restart and risk retains pending-cancel exposure", gateway_fencing_and_risk),
            ("Raft recovers a fill after leader crash and validates exposure before new orders",
             raft_venue_recovery_scenario),
        ):
            case(binary)
            print(f"PASS {name}", flush=True)
    else:
        if args.action == "raft-slow-follower":
            data = raft_slow_follower_benchmark(binary, args.orders, args.trials)
        elif args.action == "raft-commit":
            if not args.baseline_binary or not args.baseline_binary.is_file():
                parser.error("raft-commit requires a baseline executable with RAFT_STATS")
            data = raft_commit_benchmark(args.baseline_binary.resolve(), binary, args.orders,
                                         args.trials)
        elif args.action in ("venue-load", "raft-failover-load"):
            default_rates = "100,300,700,1400" if args.action == "venue-load" else "200,1400"
            try:
                rates = [int(rate) for rate in (default_rates if args.rates is None else args.rates).split(",")]
            except ValueError:
                parser.error("rates must be comma-separated positive integers")
            if min(rates) < 1:
                parser.error("rates must be comma-separated positive integers")
            if args.action == "venue-load":
                data = venue_benchmark(binary, rates, args.orders, args.fault_trials)
            else:
                try:
                    working_orders = [int(size) for size in args.working_orders.split(",")]
                except ValueError:
                    parser.error("working-order counts must be comma-separated integers")
                if min(working_orders) < 25 or args.orders < 11:
                    parser.error("raft-failover-load needs at least 25 working orders and 11 events per phase")
                data = raft_failover_load_benchmark(binary, rates, working_orders, args.orders,
                                                    args.trials)
        else:
            data = benchmark(binary, args.orders, args.trials, args.fault_trials, args.include_raft)
        result = json.dumps(data, indent=2) + "\n"
        if args.output:
            args.output.write_text(result)
        print(result, end="")


if __name__ == "__main__":
    main()
