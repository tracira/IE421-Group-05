"""Own guided incidents independently of HTTP connections."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, is_dataclass
from threading import Lock
from time import monotonic_ns
from uuid import uuid4

from .incident import TradingIncident
from .incident_recording import (
    ASSERTIONS, PARAMETERS, SCENARIO, VERSION, build_identity, outcomes, transition, validate_replay,
)


class RequestError(Exception):
    def __init__(self, status, message, **details):
        super().__init__(message)
        self.status = status
        self.body = {"error": message, **details}


class IncidentSession:
    def __init__(self, binary, build, source=None):
        self.id = uuid4().hex
        self.started_at = monotonic_ns()
        self.lock = Lock()
        self.controller = TradingIncident(binary, observe=self.observe)
        self.phase = "starting"
        self.current_action = None
        self.closing = False
        self.actions = {}
        self.events = []
        self.build = build
        self.source = source
        self.replay = {"status": "running"} if source is not None else None
        self.assertions = None

    def append(self, source, event_type, evidence):
        self.events.append({
            "sequence": len(self.events) + 1,
            "elapsed_ns": monotonic_ns() - self.started_at,
            "source": source,
            "type": event_type,
            "action_id": self.current_action,
            "evidence": evidence,
        })

    def observe(self, source, event_type, evidence):
        with self.lock:
            self.append(source, event_type, evidence)

    def allowed(self):
        if self.current_action is not None or self.closing or self.source is not None:
            return {}
        return {
            "ready": {"submit_with_lost_ack": {}},
            "ack_lost": {"stop_original_leader": {}},
            "leader_stopped": {"fill_four": {}, "retry_original_submission": {"reconnect": [False]}},
            "filled_at_venue": {
                "recover": {}, "retry_original_submission": {"reconnect": [False, True]},
            },
        }.get(self.phase, {})

    def snapshot(self, after):
        with self.lock:
            return {
                "id": self.id,
                "phase": "closing" if self.closing else self.phase,
                "allowed_actions": self.allowed(),
                "events": self.events[after:],
                "replay": self.replay,
            }

    def recording(self):
        with self.lock:
            failed = any(
                event["type"] in {"startup_failed", "action_finished", "replay_finished", "incident_closed"}
                and (event["evidence"].get("error") or event["evidence"].get("status") == "failed")
                for event in self.events
            )
            return {
                "version": VERSION,
                "scenario": SCENARIO,
                "incident_id": self.id,
                "parameters": PARAMETERS,
                "build": self.build,
                "status": "failed" if failed else "complete" if self.assertions else "partial",
                "actions": [
                    {key: record[key] for key in ("id", "action", "args", "trigger", "status")}
                    for record in self.actions.values()
                ],
                "events": self.events[:],
                "assertions": self.assertions,
                "replay": self.replay,
            }

    def start(self):
        try:
            self.controller.start()
        except Exception as error:
            with self.lock:
                self.phase = "failed"
                self.append("controller", "startup_failed", {"error": str(error)})
        else:
            with self.lock:
                self.phase = self.controller.phase

    def queue_action(self, executor, body):
        if set(body) - {"id", "action", "args"}:
            raise RequestError(400, "Unexpected action fields")
        action_id, name, args = body.get("id"), body.get("action"), body.get("args", {})
        if not isinstance(action_id, str) or not 1 <= len(action_id) <= 128:
            raise RequestError(400, "An action ID of 1 to 128 characters is required")
        if not isinstance(name, str) or not isinstance(args, dict):
            raise RequestError(400, "An action name and object arguments are required")
        reconnect = name == "retry_original_submission"
        if reconnect and (set(args) != {"reconnect"} or type(args["reconnect"]) is not bool):
            raise RequestError(400, "Retry requires a boolean reconnect argument")
        if not reconnect and args:
            raise RequestError(400, "This action takes no arguments")

        with self.lock:
            previous = self.actions.get(action_id)
            if previous is not None:
                if (previous["action"], previous["args"]) != (name, args):
                    raise RequestError(409, "Action ID already used with different arguments")
                return previous.copy()
            allowed = self.allowed()
            if name not in allowed or (reconnect and args["reconnect"] not in allowed[name]["reconnect"]):
                raise RequestError(409, "Action unavailable in this phase")
            record = self.begin_action(action_id, name, args)
            executor.submit(self.run_action, record)
            return record.copy()

    def begin_action(self, action_id, name, args):
        trigger, _ = transition(self.phase, name, args)
        record = {"id": action_id, "action": name, "args": args,
                  "trigger": trigger, "status": "in_progress"}
        self.actions[action_id] = record
        self.current_action = action_id
        self.append("controller", "action_started", record.copy())
        return record

    def run_action(self, record):
        try:
            # Only actions listed by allowed() can reach the worker.
            result = getattr(self.controller, record["action"])(**record["args"])
            with self.lock:
                assertions = outcomes(self.events, result) if self.controller.phase == "recovered" else None
        except Exception as error:
            status, details = "failed", {"error": str(error)}
        else:
            if isinstance(result, dict):
                result = {
                    key.removesuffix("_at_ns") + "_elapsed_ns" if key.endswith("_at_ns") else key:
                    value - self.started_at if key.endswith("_at_ns") else value
                    for key, value in result.items()
                }
            elif is_dataclass(result):
                result = asdict(result)
            status, details = "succeeded", {"result": result}
        with self.lock:
            self.phase = "failed" if status == "failed" else self.controller.phase
            record.update(status=status, **details)
            if status == "succeeded" and assertions is not None:
                self.assertions = assertions
            self.append("controller", "action_finished", record.copy())
            self.current_action = None

    def rerun(self):
        self.start()
        if self.phase != "ready":
            raise RuntimeError("Initial READY was not observed: " + self.events[-1]["evidence"]["error"])
        for number, step in enumerate(self.source["actions"], 1):
            with self.lock:
                if transition(self.phase, step["action"], step["args"]) is None:
                    raise RuntimeError(f"Step {number} did not observe {step['trigger']} in phase {self.phase}")
                record = self.begin_action(step["id"], step["action"], step["args"])
            self.run_action(record)
            if record["status"] != "succeeded":
                raise RuntimeError(f"Step {number} ({step['action']} after {step['trigger']}): {record['error']}")
        for field in ASSERTIONS:
            expected = self.source["assertions"][field]
            observed = self.assertions[field]
            if observed != expected:
                return {"status": "failed", "assertion": field, "expected": expected, "observed": observed}
        return {"status": "passed"}


class IncidentSessions:
    def __init__(self, binary, run_slot):
        self.binary = binary
        self.run_slot = run_slot
        self.build = build_identity(binary)
        self.lock = Lock()
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="oms-incident")
        self.sessions = {}
        self.active_id = None
        self.stopped = False

    def start(self, source=None):
        if source is not None:
            try:
                validate_replay(source)
            except ValueError as error:
                raise RequestError(400, str(error)) from error
        with self.lock:
            if self.stopped or not self.run_slot.acquire(blocking=False):
                raise RequestError(409, "A demo is already running or the server is stopping",
                                   active_id=self.active_id)
            session = IncidentSession(self.binary, self.build, source)
            self.sessions[session.id] = session
            self.active_id = session.id
            if source is None:
                self.executor.submit(session.start)
            else:
                self.executor.submit(self._rerun, session)
            return session

    def _rerun(self, session):
        try:
            result = session.rerun()
        except Exception as error:
            result = {"status": "failed", "error": str(error)}
        with session.lock:
            session.replay = result
            session.append("controller", "replay_finished", result)
        self._finish_close(session)

    def get(self, incident_id):
        with self.lock:
            session = self.sessions.get(incident_id)
            if session is None:
                raise RequestError(404, "Unknown incident")
            return session

    def discover(self):
        with self.lock:
            return {"active_id": self.active_id}

    def action(self, session, body):
        with self.lock:
            if self.stopped:
                raise RequestError(409, "Server is stopping")
            return session.queue_action(self.executor, body)

    def close(self, session):
        with self.lock:
            self._queue_close(session)
        return session.snapshot(0)

    def _queue_close(self, session):
        with session.lock:
            if session.closing or session.phase == "closed" or session.source is not None:
                return
            session.closing = True
            self.executor.submit(self._finish_close, session)

    def _finish_close(self, session):
        failure = None
        try:
            session.controller.close()
        except Exception as error:
            failure = str(error)
        finally:
            with self.lock, session.lock:
                session.closing = False
                session.phase = "closed"
                session.append("controller", "incident_closed", {"error": failure} if failure else {})
                self.active_id = None
                self.run_slot.release()

    def shutdown(self):
        with self.lock:
            self.stopped = True
            if self.active_id is not None:
                self._queue_close(self.sessions[self.active_id])
        self.executor.shutdown(wait=True)
