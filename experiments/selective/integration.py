"""Replay selective-recovery counterexample schedules against the real OMS."""

import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from experiments.evaluate import (
    expect, lab, ok, raft_addresses, raft_leader, rpc, start_raft_node, wait_for_raft_commit,
)
from experiments.selective.harness import venue_proxy

SESSION = "selective-study"
LIMIT = 200


def node_flags(selective, limit=LIMIT):
    return ("--gateway-session", SESSION, "--risk-max-exposure", str(limit),
            "--snapshot-page-size", "32", "--selective-recovery", "on" if selective else "off")


def recovery_schedule(binary, terminal):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange", flags=("--gateway-session", SESSION))
        with venue_proxy(exchange, LIMIT) as proxy, ThreadPoolExecutor(max_workers=1) as workers:
            addresses = raft_addresses(cluster)
            flags = node_flags(selective=True)
            for member in addresses:
                start_raft_node(cluster, member, addresses, proxy.port, extra_flags=flags)
            old_name, old, old_term = raft_leader(addresses)
            expect(rpc(old, "READY"), "OK READY")
            expect(rpc(old, "SUBMIT es-id es 100 ES BUY 100"), "OK es OPEN 0 100 1")
            uncertain = "SUBMIT nq-id uncertain 150 NQ BUY 100"
            proxy.drop = lambda command: command.endswith(uncertain)
            expect(rpc(old, uncertain), "ERR UNAVAILABLE")
            if terminal == "CANCELLED":
                cancel = "CANCEL cancel-id uncertain"
                proxy.drop = lambda command: command.endswith(cancel)
                expect(rpc(old, cancel), "ERR UNAVAILABLE")
            commit = int(ok(rpc(old, "STATUS")).split()[5])
            wait_for_raft_commit(addresses, commit)
            cluster.kill(old_name)
            cluster.kill("exchange")
            cluster.start("exchange", "exchange", port=exchange, flags=("--gateway-session", SESSION))

            if terminal == "FILLED":
                expect(proxy.forward("FILL nq-fill uncertain 150"), "OK R uncertain 2 FILLED 150")
            for index in range(34):
                ok(proxy.forward(f"FILL es-fill-{index} es 1"))
            watermark = proxy.forward("VENUE_HEAD").split()[1]
            row = proxy.forward(f"OPEN_AT 0 {watermark}").split()
            expect(row[2], "S,es-id,es,100,ES,BUY,100")
            expect(proxy.forward(f"OPEN_AT {row[1]} {watermark}"), "OK NONE")
            replacement, leader, term = raft_leader(addresses, excluded=(old_name,), after_term=old_term)
            pages = 0

            def second_es_page(command):
                nonlocal pages
                if command.startswith("INSTRUMENT_EVENTS ES "):
                    pages += 1
                return pages == 2

            proxy.pause = second_es_page
            interrupted = workers.submit(rpc, leader, "READY ES")
            if not proxy.paused.wait(timeout=5):
                raise AssertionError("replacement did not reach its second ES replay page")
            untouched = next(member for member in addresses if member not in (replacement, old_name))
            deadline = time.monotonic() + 4
            while rpc(addresses[untouched][0], "INSPECT es") != "OK es PARTIAL 30 100 31":
                if time.monotonic() >= deadline:
                    raise AssertionError("first replay page did not reach the surviving replica")
                time.sleep(.01)
            ok(proxy.forward("FILL es-continuing es 1"))
            start_raft_node(cluster, old_name, addresses, proxy.port, extra_flags=flags)
            cluster.kill(replacement)
            proxy.resume.set()
            try:
                interrupted.result(timeout=5)
            except OSError:
                pass
            else:
                raise AssertionError("replacement replied after its process was terminated")

            _, leader, _ = raft_leader(addresses, excluded=(replacement,), after_term=term)
            offset = len(proxy.records)
            if terminal == "FILLED":
                expect(rpc(leader, "SUBMIT too-big big 100 NQ BUY 100"), "ERR RISK_EXPOSURE")
                expect(rpc(leader, "SUBMIT safe-id safe 50 NQ BUY 100"), "OK safe OPEN 0 50 1")
            else:
                expect(rpc(leader, "SUBMIT safe-id safe 100 NQ BUY 100"), "OK safe OPEN 0 100 1")
            assert not any(command.startswith("INSTRUMENT_EVENTS ES ") for _, command, _ in proxy.records[offset:])
            expect(rpc(leader, uncertain), proxy.forward("GET uncertain"))
            expect(proxy.forward(f"FENCED {SESSION} {term} {replacement} CANCEL stale es"),
                   "ERR STALE_GATEWAY")
            ok(proxy.forward("FILL es-late es 1"))
            expect(rpc(leader, "READY"), "OK READY")
            expect(rpc(leader, "GET es"), "OK es PARTIAL 36 100 37")
            expect(rpc(leader, "GET uncertain"), proxy.forward("GET uncertain"))
            expect(proxy.forward("GET big"), "ERR UNKNOWN_ORDER")
            start_raft_node(cluster, replacement, addresses, proxy.port, extra_flags=flags)
            wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))
            for client, _ in addresses.values():
                expect(rpc(client, "INSPECT es"), "OK es PARTIAL 36 100 37")
                expect(rpc(client, "INSPECT uncertain"), proxy.forward("GET uncertain"))
                expect(rpc(client, "INSPECT safe"), proxy.forward("GET safe"))
            expect(proxy.oracle.admissions, 3)


def fill_after_cut(binary):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange", flags=("--gateway-session", SESSION))
        with venue_proxy(exchange, LIMIT) as proxy, ThreadPoolExecutor(max_workers=1) as workers:
            addresses = raft_addresses(cluster)
            for member in addresses:
                start_raft_node(cluster, member, addresses, proxy.port, extra_flags=node_flags(True))
            old_name, old, old_term = raft_leader(addresses)
            expect(rpc(old, "SUBMIT existing working 150 NQ BUY 100"), "OK working OPEN 0 150 1")
            wait_for_raft_commit(addresses, int(ok(rpc(old, "STATUS")).split()[5]))
            cluster.kill(old_name)
            _, leader, _ = raft_leader(addresses, excluded=(old_name,), after_term=old_term)
            proxy.pause = lambda command: command.startswith("INSTRUMENT_CUT NQ ")
            submission = workers.submit(rpc, leader, "SUBMIT after-cut probe 50 NQ SELL 100")
            if not proxy.paused.wait(timeout=4):
                raise AssertionError("the replacement did not capture its NQ cut")
            expect(proxy.forward("FILL just-after-head working 150"), "OK R working 2 FILLED 150")
            proxy.resume.set()
            expect(submission.result(timeout=5), "OK probe OPEN 0 50 1")
            expect(rpc(leader, "RISK NQ"), "OK RISK NQ 150 0 50 200")
            expect(proxy.oracle.exposure("NQ"), 200)
            expect(rpc(leader, "SUBMIT exceeds extra 1 NQ BUY 100"), "ERR RISK_EXPOSURE")


if __name__ == "__main__":
    for terminal in ("FILLED", "CANCELLED"):
        recovery_schedule(Path("build/oms").resolve(), terminal)
        print(f"PASS selective recovery after lost reply and replacement crash ({terminal})", flush=True)
    fill_after_cut(Path("build/oms").resolve())
    print("PASS selective admission with a same-instrument fill after the verified cut", flush=True)
