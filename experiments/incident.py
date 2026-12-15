"""Step through a lost-acknowledgment incident on a private Raft lab."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from time import monotonic_ns

from .evaluate import (
    endpoint, expect, lab, link_to, raft_addresses, raft_leader, rpc, start_raft_node, venue_fill,
)


@dataclass(frozen=True)
class SubmissionAttempt:
    member: str
    endpoint: str
    term: int
    command: str
    outcome: str
    reply: str | None = None


class TradingIncident:
    """Own one lab. Call actions sequentially, preferably inside a with block."""

    order_id = "trade"
    submit_id = "s1"
    fill_id = "f1"
    submission = f"SUBMIT {submit_id} {order_id} 10 ES BUY 100"
    open_order = f"OK {order_id} OPEN 0 10 1"
    partial_order = f"OK {order_id} PARTIAL 4 10 2"

    def __init__(self, binary, observe=None):
        self.binary = Path(binary).resolve()
        self.observe = observe
        self.phase = "new"
        self.attempts = []
        self._claims = {}
        self._claim_lock = Lock()
        self._resources = ExitStack()

    def _emit(self, source, event_type, **evidence):
        if self.observe is not None:
            self.observe(source, event_type, evidence)

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *_):
        self.close()

    @contextmanager
    def _step(self, allowed, completed):
        if self.phase not in allowed:
            raise RuntimeError(f"expected phase {' or '.join(allowed)}, got {self.phase}")
        try:
            yield
        except BaseException:
            self.phase = "failed"
            raise
        else:
            self.phase = completed

    def _observe_venue(self, command, reply):
        if command.startswith("GATEWAY_CLAIM ") and reply == "OK":
            _, _, term, member = command.split()
            key = (int(term), member)
            with self._claim_lock:
                if key in self._claims:
                    return
                self._claims[key] = monotonic_ns()
            self._emit("venue", "gateway_claimed", command=command, reply=reply,
                       member=member, term=int(term))
        elif command.split()[0] in {"VENUE_HEAD", "VENUE_NEXT", "OPEN_AT", "OPEN_PAGE"}:
            self._emit("venue", "recovery_rpc", command=command, reply=reply)

    def start(self):
        with self._step(("new",), "ready"):
            with ExitStack() as startup:
                self.cluster = startup.enter_context(lab(self.binary))
                options = ("--gateway-session", "desk")
                self.exchange = self.cluster.start("exchange", "exchange", flags=options)
                venue_link = startup.enter_context(
                    link_to(self.exchange, observe_reply=self._observe_venue)
                )
                self.addresses = raft_addresses(self.cluster)
                for name in self.addresses:
                    start_raft_node(self.cluster, name, self.addresses, venue_link.port,
                                    extra_flags=options)
                self.original = raft_leader(self.addresses)
                member, port, term = self.original
                self._emit("cluster", "leader_observed", member=member, term=term)
                reply = expect(rpc(port, "READY"), "OK READY")
                self._emit("controller", "ready", reply=reply, member=member, term=term)
                self._resources = startup.pop_all()

    def close(self):
        try:
            self._resources.close()
        finally:
            self.phase = "closed"

    def _submit(self, leader):
        member, port, term = leader
        try:
            reply = rpc(port, self.submission)
        except OSError as error:
            self._record_attempt(SubmissionAttempt(
                member, endpoint(port), term, self.submission, type(error).__name__
            ))
            raise
        self._record_attempt(SubmissionAttempt(
            member, endpoint(port), term, self.submission, "reply", reply
        ))
        return reply

    def _record_attempt(self, attempt):
        self.attempts.append(attempt)
        self._emit("trader", "submission_attempt", member=attempt.member, term=attempt.term,
                   endpoint=attempt.endpoint, command=attempt.command, reply=attempt.reply,
                   outcome=attempt.outcome, request_id=self.submit_id, order_id=self.order_id)

    def submit_with_lost_ack(self):
        with self._step(("ready",), "ack_lost"):
            expect(rpc(self.exchange, "DROP_NEXT SUBMIT"), "OK")
            expect(self._submit(self.original), "ERR UNAVAILABLE")
            reply = expect(rpc(self.exchange, f"GET {self.order_id}"), self.open_order)
            self._emit("venue", "order_observed", order_id=self.order_id, reply=reply)
            return reply

    def stop_original_leader(self):
        with self._step(("ack_lost",), "leader_stopped"):
            self.cluster.kill(self.original[0])
            self._emit("cluster", "leader_stopped", member=self.original[0], term=self.original[2])

    def fill_four(self):
        with self._step(("leader_stopped",), "filled_at_venue"):
            expect(venue_fill(self.exchange, self.fill_id, self.order_id, 4),
                   f"REPORT {self.order_id} 2 PARTIAL 4")
            reply = expect(rpc(self.exchange, f"GET {self.order_id}"), self.partial_order)
            self._emit("venue", "order_filled", order_id=self.order_id, request_id=self.fill_id, reply=reply)
            return reply

    def recover(self):
        with self._step(("filled_at_venue",), "recovered"):
            return self._recover(retry=False)

    def retry_original_submission(self, *, reconnect=False):
        if reconnect:
            with self._step(("filled_at_venue",), "recovered"):
                return self._recover(retry=True)

        phase = self.phase
        with self._step(("leader_stopped", "filled_at_venue"), phase):
            try:
                self._submit(self.original)
            except ConnectionRefusedError:
                return self.attempts[-1]
            raise AssertionError("the stopped leader's endpoint accepted a connection")

    def _recover(self, *, retry):
        old_member, _, old_term = self.original
        self.replacement = raft_leader(
            self.addresses, excluded=(old_member,), after_term=old_term, require_committed=False
        )
        member, port, term = self.replacement
        elected_at = monotonic_ns()
        self._emit("cluster", "replacement_observed", member=member, term=term)
        expect(rpc(self.exchange, f"GET {self.order_id}"), self.partial_order)

        first_command = self.submission if retry else "READY"
        command_started_at = monotonic_ns()
        first_reply = self._submit(self.replacement) if retry else rpc(port, first_command)
        command_replied_at = monotonic_ns()
        if retry:
            if first_reply not in (self.open_order, self.partial_order):
                raise AssertionError(f"unexpected retry reply {first_reply!r}")
            ready = expect(rpc(port, "READY"), "OK READY")
        else:
            ready = expect(first_reply, "OK READY")
        ready_at = monotonic_ns()
        self._emit("controller", "ready", reply=ready, member=member, term=term)
        with self._claim_lock:
            claimed_at = self._claims.get((term, member))
        if claimed_at is None:
            raise AssertionError(f"no successful venue claim from {member} in term {term}")

        order = expect(rpc(port, f"GET {self.order_id}"), self.partial_order)
        venue_order = expect(rpc(self.exchange, f"GET {self.order_id}"), order)
        risk = expect(rpc(port, "RISK ES"), "OK RISK ES 4 6 0 10")
        self._emit("trader", "order_verified", order_id=self.order_id, member=member, term=term,
                   command=f"GET {self.order_id}", reply=order)
        self._emit("trader", "risk_verified", instrument="ES", member=member, term=term,
                   command="RISK ES", reply=risk)
        expect(rpc(self.exchange, "STATUS"), "OK EXCHANGE 1 2")
        expect(rpc(self.exchange, "VENUE_HEAD"), "OK 3")
        feed = tuple(rpc(self.exchange, f"VENUE_NEXT {cursor}") for cursor in range(3))
        expect(feed, (
            f"OK 1 S,{self.submit_id},{self.order_id},10,ES,BUY,100",
            f"OK 2 R,{self.order_id},1,OPEN,0,venue-1,2",
            f"OK 3 R,{self.order_id},2,PARTIAL,4,venue-1,3",
        ))
        return {
            "member": member,
            "term": term,
            "elected_at_ns": elected_at,
            "claimed_at_ns": claimed_at,
            "first_command_started_at_ns": command_started_at,
            "first_reply_at_ns": command_replied_at,
            "ready_at_ns": ready_at,
            "first_command": first_command,
            "first_reply": first_reply,
            "ready": ready,
            "order": order,
            "venue_order": venue_order,
            "risk": risk,
            "venue_feed": feed,
        }
