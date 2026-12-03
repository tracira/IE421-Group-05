"""Compare global and selective recovery with randomized paired workloads."""

import argparse
import hashlib
import json
import platform
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import product
from pathlib import Path

from experiments.evaluate import (
    expect, lab, ok, raft_addresses, raft_leader, rpc, start_raft_node, wait_for_raft_commit,
)
from experiments.selective.harness import venue_proxy
from experiments.selective.integration import SESSION, node_flags

SYMBOLS = ("ES", "NQ")
LOCALITIES = ("ES only", "NQ only", "Split")
LATENCIES = (0, 2.5)
WORKING_PER_SYMBOL = 30
MISSED = 48
CONTINUING = 16
RISK_LIMIT = 2000
DEADLINE_MS = 250
QUANTITY = 20


def wait_until(target):
    remaining = (target - time.perf_counter_ns()) / 1_000_000_000
    if remaining > 0:
        time.sleep(remaining)


def millis(delta):
    return round(delta / 1_000_000, 3)


def trial(binary, selective, locality, latency, first):
    with lab(binary) as cluster:
        exchange = cluster.start("exchange", "exchange", flags=("--gateway-session", SESSION))
        with venue_proxy(exchange, RISK_LIMIT, latency) as proxy:
            addresses = raft_addresses(cluster)
            flags = node_flags(selective, RISK_LIMIT)
            for node in addresses:
                start_raft_node(cluster, node, addresses, proxy.port, extra_flags=flags)
            old_name, leader, term = raft_leader(addresses)
            for symbol, index in product(SYMBOLS, range(WORKING_PER_SYMBOL)):
                order = f"{symbol}-{index}"
                side = "BUY" if index % 2 == 0 else "SELL"
                expect(rpc(leader, f"SUBMIT seed-{order} {order} {QUANTITY} {symbol} {side} 100"),
                       f"OK {order} OPEN 0 {QUANTITY} 1")
            expect(rpc(leader, "READY"), "OK READY")
            wait_for_raft_commit(addresses, int(ok(rpc(leader, "STATUS")).split()[5]))
            cluster.kill(old_name)
            for index in range(MISSED):
                symbol = SYMBOLS[index % 2] if locality == "Split" else locality.split()[0]
                ok(proxy.forward(f"FILL missed-{index} {symbol}-{index % WORKING_PER_SYMBOL} 1"))

            _, leader, _ = raft_leader(addresses, excluded=(old_name,), after_term=term,
                                       require_committed=False)
            initial_requests = proxy.rpc_count()
            observed = time.perf_counter_ns()
            offered_at = {symbol: observed + (0 if symbol == first else 5_000_000)
                          for symbol in SYMBOLS}

            def ongoing_fills():
                completed = []
                for index in range(CONTINUING):
                    wait_until(observed + (index + 1) * 8_000_000)
                    order = f"{SYMBOLS[index % 2]}-{index // 2}"
                    ok(proxy.forward(f"FILL ongoing-{index} {order} 1"))
                    completed.append(time.perf_counter_ns())
                return completed

            def submit_orders(symbol):
                replies = []
                for index in range(3):
                    wait_until(offered_at[symbol] + index * 20_000_000)
                    order = f"client-{symbol}-{index}"
                    expect(rpc(leader, f"SUBMIT {order} {order} 1 {symbol} BUY 100"),
                           f"OK {order} OPEN 0 1 1")
                    replies.append(time.perf_counter_ns())
                return replies

            with ThreadPoolExecutor(max_workers=3) as workers:
                fills = workers.submit(ongoing_fills)
                submissions = {symbol: workers.submit(submit_orders, symbol)
                               for symbol in (first, next(s for s in SYMBOLS if s != first))}
                replies = {symbol: task.result() for symbol, task in submissions.items()}
                expect(rpc(leader, "READY"), "OK READY")
                fully_ready = time.perf_counter_ns()
                venue_requests = proxy.rpc_count() - initial_requests
                fill_times = fills.result()

            # The admission oracle saw each new accepted effect when it happened.
            first_at = {symbol: proxy.oracle.admitted_at[f"client-{symbol}-0"] for symbol in SYMBOLS}
            expect(proxy.oracle.admissions, 2 * WORKING_PER_SYMBOL + 6)
            expect(len(proxy.oracle.receipts), 2 * WORKING_PER_SYMBOL + 6 + MISSED + CONTINUING)
            expect(rpc(leader, "READY"), "OK READY")
            for order in proxy.oracle.orders:
                expect(rpc(leader, f"GET {order}"), proxy.forward(f"GET {order}"))
            for symbol in SYMBOLS:
                expect(int(ok(rpc(leader, f"RISK {symbol}")).split()[-1]),
                       proxy.oracle.exposure(symbol))
            proxy.checked()

            wait_ms = {symbol: millis(first_at[symbol] - offered_at[symbol]) for symbol in SYMBOLS}
            return {
                "first_requested": first,
                "election_to_first_admission_ms": {
                    symbol: millis(first_at[symbol] - observed) for symbol in SYMBOLS
                },
                "first_request_wait_ms": wait_ms,
                "election_to_first_client_reply_ms": {
                    symbol: millis(replies[symbol][0] - observed) for symbol in SYMBOLS
                },
                "waited_past_deadline": {
                    symbol: first_at[symbol] - offered_at[symbol] > DEADLINE_MS * 1_000_000
                    for symbol in SYMBOLS
                },
                "election_to_full_ready_ms": millis(fully_ready - observed),
                "venue_requests_until_full_ready": venue_requests,
                "ongoing_fills_before_full_ready": sum(t <= fully_ready for t in fill_times),
                "orders_checked": len(proxy.oracle.orders),
                "admissions_audited": proxy.oracle.admissions,
            }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/oms"))
    parser.add_argument("--blocks", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42107)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()
    if not binary.is_file() or args.blocks < 1:
        parser.error("provide a built executable and a positive block count")

    rng = random.Random(args.seed)
    workload_cells = list(product(LOCALITIES, LATENCIES))
    priorities = {}
    for cell in workload_cells:
        priorities[cell] = [SYMBOLS[index % 2] for index in range(args.blocks)]
        rng.shuffle(priorities[cell])
    data = {
        "host": platform.platform(),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "seed": args.seed,
        "blocks": args.blocks,
        "working_per_symbol": WORKING_PER_SYMBOL,
        "missed_reports": MISSED,
        "continuing_reports": CONTINUING,
        "first_admission_deadline_ms": DEADLINE_MS,
        "trials": [],
    }
    for block in range(1, args.blocks + 1):
        schedule = list(product(workload_cells, (False, True)))
        rng.shuffle(schedule)
        for (locality, latency), selective in schedule:
            mode = "Selective" if selective else "Global"
            first = priorities[locality, latency][block - 1]
            print(f"Block {block}/{args.blocks} | {locality} | {latency} ms | {mode} | {first} first",
                  file=sys.stderr, flush=True)
            result = trial(binary, selective, locality, latency, first)
            data["trials"].append(dict(block=block, locality=locality, latency_ms=latency,
                                       mode=mode, **result))
        args.output.write_text(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main()
