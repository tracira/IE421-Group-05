"""Compare desk-wide admission after ambiguous ES cancellation and leader loss."""

import argparse
import itertools
import json
import random
import statistics
import time
from pathlib import Path
from unittest.mock import patch

from experiments.evaluate import expect, lab, ok, raft_addresses, raft_leader, rpc, start_raft_node
from experiments.selective.harness import venue_proxy
from experiments.selective.integration import SESSION, node_flags


def trial(mode, cancelled, quantity, missed, second_crash=False, opposite=False, desk_limit=10):
    with lab(Path("build/oms").resolve()) as cluster:
        exchange = cluster.start("exchange", "exchange", flags=("--gateway-session", SESSION))
        with venue_proxy(exchange, 200, latency_ms=1, desk_limit=desk_limit) as proxy:
            addresses = raft_addresses(cluster)
            flags = (*node_flags(mode != "global"), "--risk-max-desk-exposure", str(desk_limit))

            def start(member):
                start_raft_node(cluster, member, addresses, proxy.port, extra_flags=flags)

            for member in addresses:
                start(member)
            old, port, term = raft_leader(addresses)
            ok(rpc(port, "SUBMIT base base 4 ES BUY 100"))
            for i in range(4 - missed):
                ok(proxy.forward(f"FILL base-{i} base 1"))
            side = "SELL" if opposite else "BUY"
            ok(rpc(port, f"SUBMIT work work 4 ES {side} 100"))
            # Place the fill just before the committed cancel reaches the venue.
            forward = proxy.forward

            def race(command, *, node=False):
                if not cancelled and command.endswith(" CANCEL cancel work"):
                    ok(forward("FILL race work 4"))
                return forward(command, node=node)

            with patch.object(proxy, "forward", side_effect=race):
                proxy.drop = lambda command: command.endswith(" CANCEL cancel work")
                expect(rpc(port, "CANCEL cancel work"), "ERR UNAVAILABLE")
            cluster.kill(old)
            for i in range(4 - missed, 4):
                ok(proxy.forward(f"FILL base-{i} base 1"))
            replacement, leader, epoch = raft_leader(addresses, excluded=(old,), after_term=term)
            probe = f"SUBMIT probe probe {quantity} NQ BUY 100"
            if second_crash:
                proxy.drop = lambda command: command.endswith(probe)
            started = time.perf_counter_ns()
            offset = len(proxy.records)
            if mode == "indexed-all":
                # ES and NQ are the entire desk. SUBMIT itself refreshes NQ.
                ok(rpc(leader, "READY ES"))
            reply = rpc(leader, probe)
            elapsed = (time.perf_counter_ns() - started) / 1e6
            calls = [command for node, command, _ in proxy.records[offset:] if node]
            venue_exposure = 4 if cancelled else (0 if opposite else 8)
            actual = venue_exposure + quantity
            expected = actual <= desk_limit
            venue_order = proxy.forward("GET probe")
            if expected:
                expect(reply, "ERR UNAVAILABLE" if second_crash else f"OK probe OPEN 0 {quantity} 1")
                expect(venue_order, f"OK probe OPEN 0 {quantity} 1")
            else:
                expect(reply, "ERR RISK_DESK_EXPOSURE")
                expect(venue_order, "ERR UNKNOWN_ORDER")
            touched_es = any(c.startswith("INSTRUMENT_CUT ES ") for c in calls)
            if mode == "targeted":
                confirmed_floor = 0 if opposite else 4 - missed
                expect(touched_es, quantity + 8 > desk_limit and quantity + confirmed_floor <= desk_limit)
            if second_crash:
                cluster.kill(replacement)
                start(old)
                _, third, _ = raft_leader(addresses, excluded=(replacement,), after_term=epoch)
                expect(rpc(third, "SUBMIT extra extra 1 YM BUY 100"), "ERR RISK_DESK_EXPOSURE")
                expect(rpc(third, probe), "OK probe OPEN 0 2 1")
                expect(proxy.forward("GET extra"), "ERR UNKNOWN_ORDER")
                expect(proxy.oracle.admissions, 3)
            return dict(desk_limit=desk_limit, mode=mode, cancelled=cancelled, quantity=quantity,
                        missed_base_fills=missed, safe=expected, accepted=venue_order.startswith("OK "),
                        venue_calls=len(calls),
                        decision_ms=elapsed, refreshed_es=touched_es)


def multiple_uncertain_symbols():
    """Release enough capacity at one symbol and leave another symbol unreplayed."""
    with lab(Path("build/oms").resolve()) as cluster:
        exchange = cluster.start("exchange", "exchange", flags=("--gateway-session", SESSION))
        with venue_proxy(exchange, 200, desk_limit=10) as proxy:
            addresses = raft_addresses(cluster)
            flags = (*node_flags(True), "--risk-max-desk-exposure", "10")
            for member in addresses:
                start_raft_node(cluster, member, addresses, proxy.port, extra_flags=flags)
            old, port, term = raft_leader(addresses)
            for symbol in ("ES", "YM"):
                ok(rpc(port, f"SUBMIT b-{symbol} long-{symbol} 2 {symbol} BUY 100"))
                ok(proxy.forward(f"FILL fb-{symbol} long-{symbol} 2"))
                ok(rpc(port, f"SUBMIT s-{symbol} sell-{symbol} 2 {symbol} SELL 100"))
            cluster.kill(old)
            for symbol in ("ES", "YM"):
                ok(proxy.forward(f"FILL fs-{symbol} sell-{symbol} 2"))
            _, leader, _ = raft_leader(addresses, excluded=(old,), after_term=term)
            for name, quantity, expected_cuts in [
                ("first", 5, ["NQ", "ES"]), ("second", 5, ["NQ", "YM"]),
            ]:
                offset = len(proxy.records)
                ok(rpc(leader, f"SUBMIT {name} {name} {quantity} NQ BUY 100"))
                cuts = [command.split()[1] for node, command, _ in proxy.records[offset:]
                        if node and command.startswith("INSTRUMENT_CUT ")]
                expect(cuts, expected_cuts)
            expect(proxy.oracle.exposure("NQ"), 10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blocks", type=int, default=0)
    parser.add_argument("--desk-limit", type=int, choices=(10, 12), default=10)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.blocks < 0:
        parser.error("--blocks must be nonnegative")
    if not args.blocks:
        trial("targeted", False, 2, 4, second_crash=True)
        trial("targeted", False, 3, 0)
        trial("targeted", True, 3, 4)
        trial("targeted", True, 7, 0)  # Already over the limit at the lower bound.
        trial("targeted", False, 7, 0, opposite=True)  # An unseen sell fill offsets the long.
        multiple_uncertain_symbols()
        print("PASS desk limit across ambiguous cancel, offline fills, lost submit reply and second crash")
        return
    rng = random.Random(421)
    results = []
    for block in range(args.blocks):
        cases = list(itertools.product(("global", "indexed-all", "targeted"), (True, False), (2, 3), (0, 4)))
        rng.shuffle(cases)
        for case in cases:
            results.append(dict(block=block, **trial(*case, desk_limit=args.desk_limit)))
        print(f"Completed block {block + 1}", flush=True)
    if args.output:
        args.output.write_text(json.dumps(results, indent=2) + "\n")
    for quantity, mode in itertools.product((2, 3), ("global", "indexed-all", "targeted")):
        rows = [r for r in results if r["quantity"] == quantity and r["mode"] == mode]
        print(quantity, mode, "median ms", round(statistics.median(r["decision_ms"] for r in rows), 2),
              "median calls", statistics.median(r["venue_calls"] for r in rows))


if __name__ == "__main__":
    main()
