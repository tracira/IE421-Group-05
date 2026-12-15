#!/usr/bin/env python3
"""Run a randomized factorial study of Raft OMS recovery costs."""

import argparse
import hashlib
import json
import platform
import random
import sys
import time
from itertools import product
from pathlib import Path

from evaluate import (
    expect, lab, ok, raft_addresses, raft_leader, rpc, start_raft_node, wait_for_raft_commit,
)

KNOWN = 250
FILL_TARGETS = 25
QUANTITY = 20
SESSION = "recovery-study"
STAGES = ("replay", "snapshot", "reconciliation")


def recovery_trial(binary, working, missed, page_size):
    orders = [f"order-{index:03}" for index in range(KNOWN)]
    commands = [f"SUBMIT submit-{order} {order} {QUANTITY} ES BUY 100" for order in orders]
    with lab(binary) as cluster:
        flags = ("--gateway-session", SESSION)
        exchange = cluster.start("exchange", "exchange", flags=flags)
        addresses = raft_addresses(cluster)
        for name in addresses:
            start_raft_node(cluster, name, addresses, exchange, extra_flags=flags + (
                "--risk-max-exposure", str((KNOWN + 1) * QUANTITY),
                "--snapshot-page-size", str(page_size),
            ))
        old_name, old, old_term = raft_leader(addresses)
        expect(rpc(old, "READY"), "OK READY")
        for command, order in zip(commands, orders):
            expect(rpc(old, command), f"OK {order} OPEN 0 {QUANTITY} 1")

        # Both book sizes have exactly the same history length. The preparatory
        # fills close orders in the small book and leave them working in the large book.
        prior_fill = QUANTITY if working == FILL_TARGETS else 1
        prior_reports = KNOWN - FILL_TARGETS
        for order in orders[FILL_TARGETS:]:
            ok(rpc(exchange, f"FILL prior-{order} {order} {prior_fill}"))
        expect(rpc(old, "READY"), "OK READY")
        start_head = 2 * KNOWN + prior_reports
        expect(rpc(exchange, "VENUE_HEAD"), f"OK {start_head}")
        commit = int(ok(rpc(old, "STATUS")).split()[5])
        wait_for_raft_commit(addresses, commit)

        crash = time.perf_counter_ns()
        cluster.kill(old_name)
        fill_command = fill_reply = None
        for index in range(missed):
            order = orders[index % FILL_TARGETS]
            filled = index // FILL_TARGETS + 1
            fill_command = f"FILL missed-{index} {order} 1"
            fill_reply = f"OK R {order} {filled + 1} PARTIAL {filled}"
            expect(rpc(exchange, fill_command), fill_reply)
        fills_finished = time.perf_counter_ns()
        expect(rpc(exchange, "VENUE_HEAD"), f"OK {start_head + missed}")
        new_name, leader, new_term = raft_leader(addresses, excluded=(old_name,),
                                                after_term=old_term, require_committed=False)
        elected = time.perf_counter_ns()
        reply = rpc(leader, "PROFILE READY")
        ready = time.perf_counter_ns()
        prefix, _, measurements = reply.partition(" RECOVERY ")
        expect(prefix, "OK READY")
        ran, *metrics = map(int, measurements.split())
        expect(ran, 1)
        expect(len(metrics), len(STAGES) * 2)
        stages = {stage: {"ns": ns, "requests": count}
                  for stage, ns, count in zip(STAGES, metrics[::2], metrics[1::2])}
        expect(stages["replay"]["requests"], missed + 1)
        expect(stages["snapshot"]["requests"], working // page_size + 1)
        expect(stages["reconciliation"]["requests"], working)
        if not 0 < sum(stage["ns"] for stage in stages.values()) < ready - elected:
            raise AssertionError("recovery stages must fit within the election-to-READY interval")

        # Verify each recovered order against both the programmed outcomes and the venue.
        # The order book and risk are checked before issuing any client retries.
        for index, order in enumerate(orders):
            if index < FILL_TARGETS:
                filled = (missed + FILL_TARGETS - 1 - index) // FILL_TARGETS
                state, sequence = ("PARTIAL" if filled else "OPEN"), filled + 1
            else:
                filled, sequence = prior_fill, 2
                state = "FILLED" if filled == QUANTITY else "PARTIAL"
            expected = f"OK {order} {state} {filled} {QUANTITY} {sequence}"
            expect(rpc(exchange, f"GET {order}"), expected)
            expect(rpc(leader, f"GET {order}"), expected)
        filled = prior_fill * prior_reports + missed
        reserve = KNOWN * QUANTITY
        expect(rpc(leader, "RISK ES"), f"OK RISK ES {filled} {reserve - filled} 0 {reserve}")

        expect(rpc(exchange, f"FENCED {SESSION} {old_term} {old_name} SUBMIT stale stale 1 ES BUY 100"),
               "ERR STALE_GATEWAY")
        expect(rpc(leader, commands[0]), rpc(exchange, f"GET {orders[0]}"))
        if fill_command:
            expect(rpc(exchange, fill_command), fill_reply)
        expect(rpc(exchange, "VENUE_HEAD"), f"OK {start_head + missed}")
        expect(rpc(exchange, "STATUS"), f"OK EXCHANGE {KNOWN} {KNOWN + prior_reports + missed}")
        expect(rpc(leader, "SUBMIT resume resume 1 ES BUY 100"), "OK resume OPEN 0 1 1")
        return {
            "snapshot_page_size": page_size,
            "working_orders": working,
            "missed_reports": missed,
            "starting_venue_watermark": start_head,
            "starting_raft_commit": commit,
            "old_leader": old_name,
            "old_term": old_term,
            "new_leader": new_name,
            "new_term": new_term,
            "crash_to_last_outage_fill_ns": fills_finished - crash if missed else None,
            "crash_to_election_ns": elected - crash,
            "election_to_ready_ns": ready - elected,
            "stages": stages,
            "orders_verified": len(orders),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/oms"))
    parser.add_argument("--blocks", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42105)
    parser.add_argument("--page-sizes", nargs="+", type=int, choices=(1, 32), default=(1, 32))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.blocks < 1 or not args.binary.is_file():
        parser.error("supply a built OMS executable and at least one block")
    if len(set(args.page_sizes)) != len(args.page_sizes):
        parser.error("each snapshot page size may appear only once")
    binary = args.binary.resolve()
    rng = random.Random(args.seed)
    trials = []
    for block in range(1, args.blocks + 1):
        conditions = list(product((25, 250), (0, 100), args.page_sizes))
        rng.shuffle(conditions)
        for working, missed, page_size in conditions:
            print(f"Block {block}/{args.blocks} | {working} working | {missed} missed | page {page_size}",
                  file=sys.stderr, flush=True)
            result = recovery_trial(binary, working, missed, page_size)
            trials.append(dict(block=block, run=len(trials) + 1, **result))
    data = {
        "host": platform.platform(),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "known_orders": KNOWN,
        "seed": args.seed,
        "blocks": args.blocks,
        "trials": trials,
    }
    args.output.write_text(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main()
