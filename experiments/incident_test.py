"""Headless checks for the guided trading incident."""

import unittest
from pathlib import Path
from unittest.mock import patch

from .incident import TradingIncident


BINARY = Path(__file__).resolve().parents[1] / "build/oms"


class IncidentTest(unittest.TestCase):
    def fill_during_outage(self, incident, *, retry_outage=False):
        self.assertEqual(incident.submit_with_lost_ack(), incident.open_order)
        self.assertEqual(incident.attempts[0].reply, "ERR UNAVAILABLE")
        with self.assertRaisesRegex(RuntimeError, "expected phase leader_stopped"):
            incident.fill_four()
        incident.stop_original_leader()
        if retry_outage:
            offline = incident.retry_original_submission()
            self.assertEqual(offline.outcome, "ConnectionRefusedError")
            self.assertEqual(offline.endpoint, incident.attempts[0].endpoint)
        self.assertEqual(incident.fill_four(), incident.partial_order)
        self.assertEqual(incident.phase, "filled_at_venue")

    def assert_recovered(self, incident, result):
        self.assertEqual(incident.phase, "recovered")
        self.assertNotEqual(result["member"], incident.original[0])
        self.assertGreater(result["term"], incident.original[2])
        self.assertLessEqual(result["elected_at_ns"], result["first_command_started_at_ns"])
        self.assertLessEqual(result["first_command_started_at_ns"], result["claimed_at_ns"])
        self.assertLessEqual(result["claimed_at_ns"], result["first_reply_at_ns"])
        self.assertLessEqual(result["first_reply_at_ns"], result["ready_at_ns"])
        self.assertEqual(result["ready"], "OK READY")
        self.assertEqual(result["order"], "OK trade PARTIAL 4 10 2")
        self.assertEqual(result["venue_order"], result["order"])
        self.assertEqual(result["risk"], "OK RISK ES 4 6 0 10")
        self.assertEqual(len(result["venue_feed"]), 3)

    def assert_lab_closed(self, incident, children):
        self.assertTrue(all(process.poll() is not None for process in children))
        self.assertFalse(incident.cluster.directory.exists())

    def test_recover_without_retry(self):
        with TradingIncident(BINARY) as incident:
            children = list(incident.cluster.children.values())
            self.fill_during_outage(incident)
            result = incident.recover()
            self.assert_recovered(incident, result)
            self.assertEqual(result["first_command"], "READY")
            self.assertEqual(len(incident.attempts), 1)
        self.assert_lab_closed(incident, children)

    def test_retry_before_and_after_reconnecting(self):
        with TradingIncident(BINARY) as incident:
            self.fill_during_outage(incident, retry_outage=True)
            result = incident.retry_original_submission(reconnect=True)
            self.assert_recovered(incident, result)
            first, offline, replacement = incident.attempts
            self.assertEqual(first.command, offline.command)
            self.assertEqual(first.command, replacement.command)
            self.assertEqual(result["first_command"], first.command)
            self.assertNotEqual(first.endpoint, replacement.endpoint)
            self.assertEqual(replacement.member, result["member"])
            self.assertEqual(replacement.reply, result["first_reply"])

    def test_abort_and_start_again(self):
        incident = TradingIncident(BINARY)
        with self.assertRaises(KeyboardInterrupt):
            with incident:
                children = list(incident.cluster.children.values())
                self.fill_during_outage(incident)
                raise KeyboardInterrupt
        incident.close()
        self.assertEqual(incident.phase, "closed")
        self.assert_lab_closed(incident, children)
        with TradingIncident(BINARY) as fresh:
            self.assertNotEqual(incident.cluster.directory, fresh.cluster.directory)
            self.assertEqual(fresh.phase, "ready")

    def test_cleanup_after_startup_failure(self):
        incident = TradingIncident(BINARY)
        children = []

        def fail_node_start(cluster, *_args, **_kwargs):
            children.extend(cluster.children.values())
            raise RuntimeError("injected node startup failure")

        with patch("experiments.incident.start_raft_node", side_effect=fail_node_start):
            with self.assertRaisesRegex(RuntimeError, "injected node startup failure"):
                incident.start()
        self.assertEqual(len(children), 1)
        self.assertEqual(incident.phase, "failed")
        self.assert_lab_closed(incident, children)


if __name__ == "__main__":
    unittest.main(verbosity=2)
