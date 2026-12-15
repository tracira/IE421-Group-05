#!/usr/bin/env python3
"""Measure Raft and venue availability during an asymmetric network partition."""

import argparse
import hashlib
import json
import platform
import random
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path

from evaluate import (
    expect, lab, link_to, ok, raft_addresses, raft_leader, raft_links, rpc,
    start_raft_node, timing_summary, venue_fill, wait_for_raft_commit,
)

SESSION = "partition-study"
CONDITIONS = ("majority-reaches-venue", "majority-isolated-from-venue")


def partition_trial(binary, condition, outage_ms):
    claims = {}
    claim_lock = threading.Lock()

    def observe_claim(command, reply):
        if command.startswith("GATEWAY_CLAIM ") and reply == "OK":
            observed = time.perf_counter_ns()
            _, _, term, node = command.split()
            with claim_lock:
                claims.setdefault((int(term), node), observed)

    with lab(binary) as cluster, ExitStack() as stack:
        flags = ("--gateway-session", SESSION)
        exchange = cluster.start("exchange", "exchange", flags=flags)
        addresses = raft_addresses(cluster)
        peer_links = raft_links(stack, addresses)
        venue_links = {name: stack.enter_context(link_to(exchange, observe_reply=observe_claim))
                       for name in addresses}
        for name, link in venue_links.items():
            start_raft_node(cluster, name, addresses, link.port, peer_links, extra_flags=flags)

        old_name, old, old_term = raft_leader(addresses)
        expect(rpc(old, "READY"), "OK READY")
        acknowledged = "SUBMIT accepted tracked 10 ES BUY 100"
        expect(rpc(old, acknowledged), "OK tracked OPEN 0 10 1")
        commit = int(ok(rpc(old, "STATUS")).split()[5])
        wait_for_raft_commit(addresses, commit)
        isolated_peer_links = [link for pair, link in peer_links.items() if old_name in pair]
        majority_venue_links = [link for name, link in venue_links.items() if name != old_name]

        if condition == CONDITIONS[1]:
            for link in majority_venue_links:
                link.cut.set()
        started = time.perf_counter_ns()
        for link in isolated_peer_links:
            link.cut.set()
        expect(venue_fill(exchange, "outage-fill", "tracked", 4), "REPORT tracked 2 PARTIAL 4")
        new_name, leader, new_term = raft_leader(
            addresses, excluded=(old_name,), after_term=old_term, require_committed=False,
        )
        elected = time.perf_counter_ns()

        restored = blocked_ready = blocked_submit = None
        if condition == CONDITIONS[1]:
            blocked_ready = expect(rpc(leader, "READY"), "ERR RECOVERY_PENDING")
            blocked_submit = expect(rpc(leader, "SUBMIT blocked blocked 1 ES BUY 100"),
                                    "ERR RECOVERY_PENDING")
            expect(rpc(exchange, "GET blocked"), "ERR UNKNOWN_ORDER")
            with claim_lock:
                expect(claims.get((new_term, new_name)), None)
            remaining = (elected + outage_ms * 1_000_000 - time.perf_counter_ns()) / 1_000_000_000
            if remaining > 0:
                time.sleep(remaining)
            for link in majority_venue_links:
                link.cut.clear()
            restored = time.perf_counter_ns()

        expect(rpc(leader, "READY"), "OK READY")
        ready = time.perf_counter_ns()
        with claim_lock:
            takeover = claims[new_term, new_name]
        if not (restored or elected) <= takeover <= ready:
            raise AssertionError("gateway takeover occurred outside the readiness interval")
        expect(rpc(leader, "SUBMIT resume fresh 1 NQ BUY 100"), "OK fresh OPEN 0 1 1")
        resumed = time.perf_counter_ns()

        # Check the live isolated process and send a delayed request over its
        # still-connected venue path with the former owner's actual term and ID.
        expect(ok(rpc(old, "STATUS")).split()[2:4], ["LEADER", str(old_term)])
        expect(rpc(venue_links[old_name].port, "GET tracked"), "OK tracked PARTIAL 4 10 2")
        stale = f"FENCED {SESSION} {old_term} {old_name}"
        expect(rpc(venue_links[old_name].port, f"{stale} SUBMIT stale stale 1 ES BUY 100"),
               "ERR STALE_GATEWAY")
        expect(rpc(venue_links[old_name].port, f"{stale} CANCEL stale-cancel tracked"),
               "ERR STALE_GATEWAY")
        minority_reply = expect(rpc(old, "SUBMIT minority minority 1 ES BUY 100"),
                                "ERR RAFT_NO_QUORUM")
        minority_status = ok(rpc(old, "STATUS")).split()
        if int(minority_status[6]) <= int(minority_status[5]):
            raise AssertionError("expected an uncommitted proposal on the isolated leader")

        expect(rpc(leader, "GET tracked"), "OK tracked PARTIAL 4 10 2")
        expect(rpc(leader, "RISK ES"), "OK RISK ES 4 6 0 10")
        expect(rpc(leader, acknowledged), "OK tracked PARTIAL 4 10 2")
        expect(rpc(exchange, "STATUS"), "OK EXCHANGE 2 3")
        for order in ("minority", "blocked", "stale"):
            expect(rpc(exchange, f"GET {order}"), "ERR UNKNOWN_ORDER")

        final_commit = int(ok(rpc(leader, "STATUS")).split()[5])
        healed = time.perf_counter_ns()
        for link in isolated_peer_links:
            link.cut.clear()
        wait_for_raft_commit(addresses, final_commit)
        converged = time.perf_counter_ns()
        for client, _ in addresses.values():
            state = ok(rpc(client, "STATUS")).split()
            expect(state[3:], [str(new_term), new_name, str(final_commit), str(final_commit)])
            for order in ("tracked", "fresh", "minority", "blocked", "stale"):
                expect(rpc(client, f"INSPECT {order}"), rpc(exchange, f"GET {order}"))
        expect(rpc(old, "GET tracked"), f"ERR NOT_LEADER {new_name}")

        def elapsed(start, end):
            return round((end - start) / 1_000_000, 3)

        return {
            "condition": condition,
            "old_leader": old_name,
            "old_term": old_term,
            "replacement": new_name,
            "replacement_term": new_term,
            "partition_to_election_ms": elapsed(started, elected),
            "partition_to_takeover_ms": elapsed(started, takeover),
            "partition_to_ready_ms": elapsed(started, ready),
            "partition_to_first_order_ms": elapsed(started, resumed),
            "election_to_takeover_ms": elapsed(elected, takeover),
            "election_to_ready_ms": elapsed(elected, ready),
            "takeover_to_ready_ms": elapsed(takeover, ready),
            "election_to_venue_restore_ms": elapsed(elected, restored) if restored else None,
            "venue_restore_to_ready_ms": elapsed(restored, ready) if restored else None,
            "heal_to_replica_commit_ms": elapsed(healed, converged),
            "blocked_ready": blocked_ready,
            "blocked_submit": blocked_submit,
            "minority_submit": minority_reply,
            "replicas_verified": len(addresses),
            "venue_orders": 2,
            "venue_requests": 3,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/oms"))
    parser.add_argument("--blocks", type=int, default=12)
    parser.add_argument("--seed", type=int, default=42106)
    parser.add_argument("--outage-ms", type=int, default=300)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or args.blocks < 1 or args.outage_ms < 1:
        parser.error("provide a built OMS executable and positive block and outage values")

    rng = random.Random(args.seed)
    trials = []
    for block in range(1, args.blocks + 1):
        conditions = list(CONDITIONS)
        rng.shuffle(conditions)
        for condition in conditions:
            print(f"Block {block}/{args.blocks} | {condition}", file=sys.stderr, flush=True)
            result = partition_trial(binary, condition, args.outage_ms)
            trials.append(dict(block=block, run=len(trials) + 1, **result))
    summaries = {}
    for condition in CONDITIONS:
        group = [trial for trial in trials if trial["condition"] == condition]
        summaries[condition] = {
            field: timing_summary([trial[field] for trial in group])
            for field, value in group[0].items() if field.endswith("_ms") and value is not None
        }
    data = {
        "host": platform.platform(),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "seed": args.seed,
        "blocks": args.blocks,
        "minimum_post_election_venue_outage_ms": args.outage_ms,
        "trials": trials,
        "summary": summaries,
    }
    args.output.write_text(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main()
