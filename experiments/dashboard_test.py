"""Exercise incident sessions through the loopback HTTP API."""

import json
import unittest
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from threading import Event, Thread
from time import monotonic, sleep
from unittest.mock import patch

from .dashboard import API, Dashboard, DashboardServer
from .incident import TradingIncident


class DashboardTest(unittest.TestCase):
    def setUp(self):
        log = patch.object(Dashboard, "log_message")
        log.start()
        self.addCleanup(log.stop)
        self.launch_server()

    def launch_server(self):
        self.server = DashboardServer(("127.0.0.1", 0))
        worker = Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02})
        worker.start()
        self.addCleanup(worker.join, 5)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def request(self, path, body=None, *, origin=None):
        connection = HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            if body is None:
                connection.request("GET", path)
            else:
                connection.request("POST", path, json.dumps(body), headers={
                    "Content-Type": "application/json",
                    "Origin": origin or f"http://127.0.0.1:{self.server.server_port}",
                })
            response = connection.getresponse()
            payload = response.read()
            if response.getheader("Content-Type") == "application/json":
                payload = json.loads(payload)
            return response.status, payload
        finally:
            connection.close()

    def wait_for(self, path, condition):
        deadline = monotonic() + 8
        while monotonic() < deadline:
            self.assertEqual((response := self.request(path))[0], 200)
            if condition(response[1]):
                return response[1]
            sleep(0.02)
        self.fail(f"Incident did not reach expected state: {response}")

    def start(self):
        status, session = self.request(API, {})
        self.assertEqual(status, 201)
        path = f"{API}/{session['id']}"
        self.wait_for(path, lambda snapshot: snapshot["phase"] == "ready")
        return session["id"], path

    def action(self, path, action_id, action, **args):
        body = {"id": action_id, "action": action, "args": args}
        self.assertEqual(self.request(path + "/actions", body)[0], 202)
        snapshot = self.wait_for(path, lambda state: any(
            event["type"] == "action_finished" and event["action_id"] == action_id
            for event in state["events"]
        ))
        return snapshot

    def test_reconnect_conflicts_and_recovery_evidence(self):
        incident_id, path = self.start()
        self.assertEqual(self.request(API), (200, {"active_id": incident_id}))
        self.assertEqual(self.request(API, {})[1]["active_id"], incident_id)
        self.assertEqual(self.request("/run", {})[0], 409)
        self.assertEqual(self.request(path + "/actions", {"id": "early", "action": "fill_four"})[0], 409)
        self.action(path, "order", "submit_with_lost_ack")

        controller = self.server.incidents.get(incident_id).controller
        entered, release = Event(), Event()
        stop = controller.stop_original_leader

        def hold_stop():
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release stop")
            stop()

        body = {"id": "kill", "action": "stop_original_leader"}
        with patch.object(controller, "stop_original_leader", side_effect=hold_stop) as fault:
            with ThreadPoolExecutor(2) as clients:
                try:
                    responses = list(clients.map(lambda _: self.request(path + "/actions", body), range(2)))
                    self.assertTrue(entered.wait(2))
                    self.assertEqual(responses[0], responses[1])
                    self.assertEqual(responses[0][0], 202)
                    self.assertEqual(self.request(path + "/actions", dict(body, action="recover"))[0], 409)
                    self.assertEqual(self.request(path + "/actions", dict(body, id="other"))[0], 409)
                finally:
                    release.set()
            stopped = self.wait_for(path, lambda state: state["phase"] == "leader_stopped")
            self.assertEqual(self.request(path + "/actions", body)[1]["status"], "succeeded")
            fault.assert_called_once()

        cursor = stopped["events"][-1]["sequence"]
        for _ in range(3):
            self.assertEqual(self.request(f"{path}?after={cursor}")[1]["events"], [])
        self.assertEqual(self.request(path)[1]["events"], stopped["events"])
        self.assertEqual(self.request(path + "/actions", {
            "id": "bad", "action": "retry_original_submission", "args": {"reconnect": 0},
        })[0], 400)

        self.action(path, "fill", "fill_four")
        state = self.action(path, "retry", "retry_original_submission", reconnect=True)
        self.assertEqual(state["phase"], "recovered")
        recovery = [event for event in state["events"] if event["action_id"] == "retry"]
        kinds = [event["type"] for event in recovery]
        expected = ["replacement_observed", "gateway_claimed", "ready", "order_verified", "risk_verified"]
        self.assertEqual([kind for kind in kinds if kind in expected], expected)
        commands = [event["evidence"]["command"] for event in recovery if event["type"] == "recovery_rpc"]
        self.assertTrue(any(command.startswith("VENUE_NEXT ") for command in commands))
        self.assertTrue(any(command.startswith("OPEN_AT ") for command in commands))
        self.assertEqual(recovery[-1]["evidence"]["result"]["order"], "OK trade PARTIAL 4 10 2")
        self.assertEqual(self.request(path + "/actions", {
            "id": "retry", "action": "retry_original_submission", "args": {"reconnect": False},
        })[0], 409)
        self.assertEqual([event["elapsed_ns"] for event in recovery],
                         sorted(event["elapsed_ns"] for event in recovery))

    def test_failed_action_releases_lab_on_close(self):
        incident_id, path = self.start()
        controller = self.server.incidents.get(incident_id).controller
        children = list(controller.cluster.children.values())
        self.assertEqual(self.request(path + "/close", {}, origin="http://example.test")[0], 403)
        with patch.object(controller, "submit_with_lost_ack", side_effect=RuntimeError("test failure")):
            state = self.action(path, "fail", "submit_with_lost_ack")
        self.assertEqual(state["phase"], "failed")
        self.assertEqual(state["events"][-1]["evidence"]["error"], "test failure")
        self.assertIn(self.request(path + "/close", {})[0], (200, 202))
        closed = self.wait_for(path, lambda state: state["phase"] == "closed")
        self.assertEqual(self.request(path + "/close", {}), (200, closed))
        self.assertTrue(all(process.poll() is not None for process in children))
        self.assertIsNone(self.request(API)[1]["active_id"])
        for route, marker in [
            ("/", b"Trading incident console"),
            ("/guided.js", b"function incidentState"),
            ("/guided.css", b".order-views"),
            ("/recording.js", b"function readRecording"),
            ("/demo", b"Run failover demo"),
        ]:
            status, page = self.request(route)
            self.assertEqual(status, 200)
            self.assertIn(marker, page)
        status, stream = self.request("/run", {})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(stream.splitlines()[-1])["title"], "First new order accepted")
        fresh_id, fresh_path = self.start()
        self.assertNotEqual(path, fresh_path)
        fresh = self.server.incidents.get(fresh_id).controller
        fresh_children = list(fresh.cluster.children.values())
        self.server.shutdown()
        self.server.server_close()
        self.assertTrue(all(process.poll() is not None for process in fresh_children))

    def capture_recording(self, retry):
        _, path = self.start()
        self.action(path, "order", "submit_with_lost_ack")
        self.action(path, "kill", "stop_original_leader")
        partial = self.request(path + "/recording")[1]
        self.assertEqual(partial["status"], "partial")
        if retry:
            self.action(path, "offline", "retry_original_submission", reconnect=False)
        self.action(path, "fill", "fill_four")
        if retry:
            self.action(path, "reconnect", "retry_original_submission", reconnect=True)
        else:
            self.action(path, "recover", "recover")
        status, recording = self.request(path + "/recording")
        self.assertEqual(status, 200)
        self.assertEqual(recording["status"], "complete")
        self.assertEqual(recording["version"], 1)
        self.assertIn("binary_sha256", recording["build"])
        self.assertEqual(recording["assertions"]["durable_submissions"], 1)
        self.assertEqual(recording["assertions"]["durable_fills"], 1)
        self.assertEqual(recording["assertions"]["oms_order"], "OK trade PARTIAL 4 10 2")
        self.assertNotIn("endpoint", json.dumps(recording["actions"]))
        self.request(path + "/close", {})
        self.wait_for(path, lambda state: state["phase"] == "closed")
        return recording, partial

    def rerun(self, source):
        status, session = self.request(API + "/rerun", source)
        self.assertEqual(status, 201, session)
        path = f"{API}/{session['id']}"
        state = self.wait_for(path, lambda snapshot: snapshot["phase"] == "closed")
        self.assertEqual(self.request(path + "/source"), (200, source))
        self.assertIsNone(self.request(API)[1]["active_id"])
        return state, self.request(path + "/recording")[1]

    def test_recordings_survive_restart_and_rerun_both_branches(self):
        retry, partial = self.capture_recording(retry=True)
        no_retry, _ = self.capture_recording(retry=False)
        self.server.shutdown()
        self.server.server_close()
        self.launch_server()

        unsupported = deepcopy(retry)
        unsupported["actions"][0]["action"] = "unsupported"
        malformed = deepcopy(retry)
        malformed["events"][0]["sequence"] = -1
        for invalid in (unsupported, malformed, partial):
            status, _ = self.request(API + "/rerun", invalid)
            self.assertEqual(status, 400)
            self.assertIsNone(self.request(API)[1]["active_id"])

        for source in (retry, retry, retry, no_retry):
            state, rerun = self.rerun(source)
            self.assertEqual(state["replay"], {"status": "passed"})
            self.assertEqual(rerun["assertions"], source["assertions"])
            self.assertEqual(rerun["actions"], source["actions"])
            self.assertNotEqual(rerun["incident_id"], source["incident_id"])
            self.assertNotEqual(rerun["events"], source["events"])

        wrong = deepcopy(retry)
        wrong["assertions"]["risk"] = "OK RISK ES 4 6 0 11"
        state, rerun = self.rerun(wrong)
        self.assertEqual(state["replay"], {
            "status": "failed", "assertion": "risk",
            "expected": "OK RISK ES 4 6 0 11", "observed": "OK RISK ES 4 6 0 10",
        })
        self.assertEqual(rerun["status"], "failed")
        self.assertEqual(rerun["assertions"], retry["assertions"])

        with patch.object(TradingIncident, "_recover", side_effect=TimeoutError("replacement unavailable")):
            state, interrupted = self.rerun(no_retry)
        self.assertEqual(state["replay"]["status"], "failed")
        self.assertIn("venue_partial_before_replacement_command", state["replay"]["error"])
        self.assertIn("replacement unavailable", state["replay"]["error"])
        self.assertEqual(interrupted["status"], "failed")
        self.assertIsNone(interrupted["assertions"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
