"""Versioned guided incident recordings and replay assertions."""

import hashlib
import subprocess
from pathlib import Path


VERSION = 1
MAX_RECORDING_BYTES = 2 * 1024 * 1024
SCENARIO = "lost-acknowledgment"
PARAMETERS = {"order_id": "trade", "request_id": "s1", "fill_id": "f1",
              "instrument": "ES", "side": "BUY", "quantity": 10, "price": 100, "fill_quantity": 4}

# Each transition is driven by a successful controller observation, without a wall-clock trigger.
TRANSITIONS = {
    "ready": {"submit_with_lost_ack": ("ready_confirmed", "ack_lost")},
    "ack_lost": {"stop_original_leader": ("submit_unavailable_and_venue_open", "leader_stopped")},
    "leader_stopped": {"fill_four": ("original_leader_stopped", "filled_at_venue")},
    "filled_at_venue": {"recover": ("venue_partial_before_replacement_command", "recovered")},
}
ASSERTIONS = {
    "lost_reply": bool,
    "higher_term_replacement": bool,
    "gateway_takeover": bool,
    "ready": str,
    "oms_order": str,
    "venue_order": str,
    "risk": str,
    "durable_submissions": int,
    "durable_fills": int,
}
EVENT_FIELDS = {
    "leader_observed": ("member", "term"),
    "leader_stopped": ("member", "term"),
    "replacement_observed": ("member", "term"),
    "gateway_claimed": ("member", "term", "command", "reply"),
    "ready": ("member", "term", "reply"),
    "recovery_rpc": ("command", "reply"),
    "submission_attempt": ("member", "term", "outcome"),
    "order_observed": ("reply",),
    "order_filled": ("reply",),
    "order_verified": ("reply",),
    "risk_verified": ("reply",),
    "action_started": ("action", "status"),
    "action_finished": ("action", "status"),
    "startup_failed": ("error",),
    "incident_closed": (),
    "replay_finished": ("status",),
}


def transition(phase, action, args):
    if action == "retry_original_submission" and set(args) == {"reconnect"}:
        if args["reconnect"] is True and phase == "filled_at_venue":
            return "venue_partial_before_replacement_command", "recovered"
        if args["reconnect"] is False and phase in {"leader_stopped", "filled_at_venue"}:
            return "original_leader_stopped", phase
    if not args:
        return TRANSITIONS.get(phase, {}).get(action)
    return None


def build_identity(binary):
    root = Path(__file__).resolve().parents[1]

    def git(*args):
        return subprocess.check_output(
            ["git", *args], cwd=root, stderr=subprocess.DEVNULL, timeout=3, text=True
        ).strip()

    identity = {}
    try:
        identity["checkout_revision"] = git("rev-parse", "HEAD")
        identity["checkout_modified"] = bool(git("status", "--porcelain"))
    except (OSError, subprocess.SubprocessError):
        pass
    try:
        identity["binary_sha256"] = hashlib.sha256(Path(binary).read_bytes()).hexdigest()
    except OSError:
        pass
    return identity


def outcomes(events, result):
    leader = next(data["evidence"] for data in events if data["type"] == "leader_observed")
    replacement = next(data["evidence"] for data in events if data["type"] == "replacement_observed")
    initial_attempt = next(data["evidence"] for data in events if data["type"] == "submission_attempt")
    rows = [row.split(" ", 2)[2].split(",") for row in result["venue_feed"]]
    return {
        "lost_reply": initial_attempt["reply"] == "ERR UNAVAILABLE",
        "higher_term_replacement": replacement["term"] > leader["term"]
        and replacement["member"] != leader["member"],
        "gateway_takeover": any(
            event["type"] == "gateway_claimed"
            and all(event["evidence"][field] == replacement[field] for field in ("member", "term"))
            and event["evidence"]["reply"] == "OK" for event in events
        ),
        "ready": result["ready"],
        "oms_order": result["order"],
        "venue_order": result["venue_order"],
        "risk": result["risk"],
        "durable_submissions": sum(row[0] == "S" for row in rows),
        "durable_fills": sum(row[0] == "R" and int(row[4]) > 0 for row in rows),
    }


def validate_replay(recording):
    """Validate the entire replay plan before allocating a lab."""
    if type(recording.get("version")) is not int or recording["version"] != VERSION:
        raise ValueError("Unsupported recording version")
    if recording.get("scenario") != SCENARIO or recording.get("parameters") != PARAMETERS:
        raise ValueError("Unsupported scenario or starting parameters")
    if recording.get("status") != "complete":
        raise ValueError("Only complete guided recordings can be rerun")
    actions = recording.get("actions")
    if not isinstance(actions, list):
        raise ValueError("Missing ordered actions")
    phase = "ready"
    ids = set()
    for index, step in enumerate(actions, 1):
        if not isinstance(step, dict):
            raise ValueError(f"Invalid replay step {index}")
        action_id, action, args = (step.get(key) for key in ("id", "action", "args"))
        if not isinstance(action_id, str) or not 1 <= len(action_id) <= 128 or action_id in ids:
            raise ValueError(f"Invalid or duplicate action ID at step {index}")
        ids.add(action_id)
        if not isinstance(action, str) or not isinstance(args, dict):
            raise ValueError(f"Invalid action at step {index}")
        change = transition(phase, action, args)
        if not change or step.get("trigger") != change[0] or step.get("status") != "succeeded":
            raise ValueError(f"Unsupported action or trigger at step {index}")
        phase = change[1]
    if phase != "recovered":
        raise ValueError("Recording has no completed recovery")
    assertions = recording.get("assertions")
    if not isinstance(assertions, dict) or set(assertions) != ASSERTIONS.keys() or any(
        type(assertions[key]) is not expected for key, expected in ASSERTIONS.items()
    ):
        raise ValueError("Invalid final assertions")
    events = recording.get("events")
    if not isinstance(events, list):
        raise ValueError("Missing event journal")
    elapsed = 0
    stopped = False
    for sequence, event in enumerate(events, 1):
        if (not isinstance(event, dict) or type(event.get("sequence")) is not int
                or event["sequence"] != sequence or type(event.get("elapsed_ns")) is not int
                or event["elapsed_ns"] < elapsed or not isinstance(event.get("type"), str)
                or event["type"] not in EVENT_FIELDS or not isinstance(event.get("evidence"), dict)
                or event.get("source") not in ("cluster", "controller", "trader", "venue")):
            raise ValueError(f"Invalid event at sequence {sequence}")
        fields = event["evidence"]
        if (any(type(fields.get(key)) is not (int if key == "term" else str)
                for key in EVENT_FIELDS[event["type"]])
                or (event["type"] == "replacement_observed" and not stopped)
                or (event["type"] == "submission_attempt" and fields.get("reply") is not None
                    and not isinstance(fields["reply"], str))):
            raise ValueError(f"Invalid evidence at sequence {sequence}")
        stopped |= event["type"] == "leader_stopped"
        elapsed = event["elapsed_ns"]
