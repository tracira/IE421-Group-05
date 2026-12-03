#!/usr/bin/env python3
"""Exhaustively explore the abstract selective admission protocol."""

import argparse
import json
from collections import deque
from dataclasses import dataclass, replace
from itertools import product
from pathlib import Path

ABSENT, OPEN, PARTIAL, FILLED, CANCELLED, PARTIAL_CANCEL = range(6)
CAPTURE_NONE = -1
SYMBOLS = ("ES", "NQ")
LIMIT = 3
LAST_EPOCH = 3
MODES = ("safe", "working-only", "skip-reservation", "unfenced", "duplicate-effect")
FILLED_QUANTITY = (0, 0, 1, 2, 0, 1)
WORKING_QUANTITY = (0, 2, 1, 0, 0, 0)


def at(pair, index, value):
    return pair[:index] + (value,) + pair[index + 1:]


@dataclass(frozen=True)
class State:
    epoch: int = 1
    owner: int = 1
    alive: bool = True
    venue: tuple = (ABSENT, ABSENT)
    delayed: int = 3
    cuts: tuple = (CAPTURE_NONE, CAPTURE_NONE)
    verified: int = 0
    intent: bool = False
    queued_epoch: int = 0
    accepted: bool = False
    acknowledged: bool = False


def reserved(history, pending=False):
    return FILLED_QUANTITY[history] + WORKING_QUANTITY[history] + (
        2 if pending and history == ABSENT else 0
    )


def events(state, mode):
    def deliver_old(index, delivery_epoch):
        bit = 1 << index
        consumed = replace(state, delayed=state.delayed & ~bit)
        if delivery_epoch != state.owner and mode != "unfenced":
            return consumed, None
        if delivery_epoch != state.owner:
            return consumed, "stale owner executed an exchange write"
        if state.venue[index] == ABSENT:
            consumed = replace(consumed, venue=at(state.venue, index, OPEN))
            if index == 1 and state.accepted:
                return consumed, "unreserved historical order exceeded venue exposure"
        return consumed, None

    if state.alive and state.epoch < LAST_EPOCH:
        yield "crash", replace(state, alive=False, cuts=(CAPTURE_NONE, CAPTURE_NONE), verified=0), None
    if not state.alive:
        yield "elect", replace(state, alive=True, epoch=state.epoch + 1), None
    if state.alive and state.epoch != state.owner:
        yield "claim", replace(state, owner=state.epoch), None

    authorized = state.alive and state.epoch == state.owner and state.epoch > 1
    for index, symbol in enumerate(SYMBOLS):
        bit = 1 << index
        history = state.venue[index]
        if state.delayed & bit:
            # Both original two-unit buys were committed before their term-one send.
            updated, error = deliver_old(index, 1)
            yield f"deliver delayed {symbol}", updated, error
        if history == OPEN:
            yield f"partial fill {symbol}", replace(state, venue=at(state.venue, index, PARTIAL)), None
        if history in (OPEN, PARTIAL):
            yield f"full fill {symbol}", replace(state, venue=at(state.venue, index, FILLED)), None
            terminal = CANCELLED if history == OPEN else PARTIAL_CANCEL
            yield f"cancel {symbol}", replace(state, venue=at(state.venue, index, terminal)), None
        if not authorized:
            continue
        if state.cuts[index] == CAPTURE_NONE:
            yield f"capture {symbol}", replace(state, cuts=at(state.cuts, index, history)), None
        elif not state.verified & bit:
            yield f"verify {symbol}", replace(state, verified=state.verified | bit), None
        if history == ABSENT:
            # Reconciliation retries the same historical ID. The reply may be lost.
            updated, error = deliver_old(index, state.epoch)
            yield f"retry historical {symbol}", replace(updated, delayed=state.delayed), error

    if authorized and state.verified & 2 and not state.intent:
        cut = state.cuts[1]
        if mode == "working-only":
            estimate = WORKING_QUANTITY[cut]
        else:
            estimate = reserved(cut, pending=mode != "skip-reservation")
        # A retained reservation is conservative. A later refresh would observe
        # the cancellation, or observe a fill and continue to reject the buy.
        if estimate + 2 <= LIMIT:
            yield "commit new NQ intent", replace(state, intent=True), None

    if state.intent and authorized and state.queued_epoch == 0 and not state.acknowledged:
        yield "send same new NQ request ID", replace(state, queued_epoch=state.epoch), None
    if state.queued_epoch:
        updated = replace(state, queued_epoch=0)
        if state.queued_epoch != state.owner:
            yield "reject displaced NQ send", updated, None
        elif state.accepted:
            error = "duplicate new NQ effect" if mode == "duplicate-effect" else None
            yield "replay durable NQ receipt", updated, error
        else:
            error = ("admitted above venue exposure limit"
                     if reserved(state.venue[1]) + 2 > LIMIT else None)
            yield "venue accepts NQ; response lost or delayed", replace(updated, accepted=True), error
    if state.accepted and not state.acknowledged:
        yield "receive NQ receipt", replace(state, acknowledged=True), None


def explore(mode):
    initial = State()
    frontier = deque([initial])
    previous = {initial: None}
    transitions = 0
    coverage = {
        "replacement_crash_after_verified_cut": False,
        "es_fill_after_es_cut": False,
        "nq_fill_after_nq_cut": False,
        "lost_reply_followed_by_retry": False,
        "admitted_nq_with_es_unverified": False,
        "delayed_write_after_takeover": False,
    }
    while frontier:
        current = frontier.popleft()
        for action, updated, error in events(current, mode):
            transitions += 1
            coverage["replacement_crash_after_verified_cut"] |= (
                action == "crash" and current.epoch == 2 and bool(current.verified)
            )
            for index, symbol in enumerate(SYMBOLS):
                coverage[f"{symbol.lower()}_fill_after_{symbol.lower()}_cut"] |= (
                    "fill" in action and action.endswith(symbol) and bool(current.verified & (1 << index))
                )
            coverage["lost_reply_followed_by_retry"] |= action == "replay durable NQ receipt"
            coverage["admitted_nq_with_es_unverified"] |= (
                action.startswith("venue accepts NQ") and not current.verified & 1
            )
            coverage["delayed_write_after_takeover"] |= action.startswith("deliver delayed") and current.owner > 1
            if error:
                trace = [action]
                while previous[current] is not None:
                    current, step = previous[current]
                    trace.append(step)
                return dict(states=len(previous), transitions=transitions,
                            counterexample=list(reversed(trace)), violation=error)
            if updated not in previous:
                previous[updated] = (current, action)
                frontier.append(updated)
    return dict(states=len(previous), transitions=transitions, coverage=coverage)


def replay(mode, trace, state=State()):
    error = None
    for step in trace:
        if error:
            raise AssertionError("trace continued after its violation")
        [(state, error)] = [(after, error) for action, after, error in events(state, mode) if action == step]
    return state, error


def terminal_histories():
    prefix = ["deliver delayed NQ"]
    recovery = ["crash", "elect", "claim", "capture NQ", "verify NQ"]
    submit = ["commit new NQ intent", "send same new NQ request ID",
              "venue accepts NQ; response lost or delayed"]
    filled = prefix + ["full fill NQ"] + recovery
    cancelled = prefix + ["cancel NQ"] + recovery
    after_fill, _ = replay("safe", filled)
    after_cancel, _ = replay("safe", cancelled)
    assert WORKING_QUANTITY[after_fill.venue[1]] == WORKING_QUANTITY[after_cancel.venue[1]] == 0
    assert not any(action == submit[0] for action, _, _ in events(after_fill, "safe"))
    assert replay("safe", cancelled + submit)[1] is None
    failure = replay("working-only", filled + submit)[1]
    assert failure == "admitted above venue exposure limit"
    return dict(filled=filled, cancelled=cancelled, working_only_violation=filled + submit)


def quiescent_cases():
    # Assume each pending ID can now be resolved and no new orders or fills
    # arrive during a fresh cut. Each state gets a finite readiness decision.
    count = 0
    for epoch, es, nq in product((2, 3), range(6), range(6)):
        current = State(epoch=epoch, owner=epoch, venue=(es, nq), delayed=0)
        resolve = [f"retry historical {symbol}" for symbol, order in zip(SYMBOLS, (es, nq))
                   if order == ABSENT]
        current, error = replay("safe", resolve + ["capture NQ", "verify NQ"], current)
        assert error is None
        decision = any(action == "commit new NQ intent" for action, _, _ in events(current, "safe"))
        assert decision == (reserved(current.venue[1]) + 2 <= LIMIT)
        count += 1
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    results = {mode: explore(mode) for mode in MODES}
    assert all(results["safe"]["coverage"].values()), results["safe"]
    for mode in MODES[1:]:
        finding = results[mode]
        assert replay(mode, finding["counterexample"])[1] == finding["violation"]
    results["empty_snapshot_histories"] = terminal_histories()
    results["quiescent_decisions_checked"] = quiescent_cases()
    args.output.write_text(json.dumps(results, indent=2) + "\n")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
