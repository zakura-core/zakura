#!/usr/bin/env python3

from __future__ import annotations

import argparse
import copy
import http.client
import importlib.util
import json
import sys
import unittest
import threading
import tempfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch


SCRIPT_PATH = Path(__file__).with_name("zakura-cluster-watchdog.py")
SPEC = importlib.util.spec_from_file_location("zakura_cluster_watchdog", SCRIPT_PATH)
assert SPEC is not None and SPEC.loader is not None
watchdog = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = watchdog
SPEC.loader.exec_module(watchdog)


def make_args(**overrides):
    defaults = {
        "down_after": 600.0,
        "stalled_after": 600.0,
        "shared_stalled_after": 1800.0,
        "starting_grace": 120.0,
        "dashboard_down_after": 600.0,
        "request_timeout": 20.0,
        "slack_timeout": 20.0,
        "suppression_file": Path("/nonexistent/zakura-watchdog-suppression"),
        "slack_webhook": None,
        "dry_run": True,
    }
    defaults.update(overrides)
    return argparse.Namespace(**defaults)


class ApplyDiagnosticsTests(unittest.TestCase):
    def test_alert_distinguishes_reactor_work_from_commit_ownership(self):
        fleet = watchdog.Fleet(
            name="testnet", url="http://localhost/data", dashboard_url="http://localhost"
        )
        row = {
            "name": "node",
            "health": "stale",
            "height": 4355419,
            "alert_diagnostics": {
                "metrics_available": True,
                "metrics": {
                    "sync_block_applying": 0,
                    "sync_zakura_apply_operations": 5,
                    "sync_zakura_apply_in_flight": 5,
                    "sync_zakura_apply_oldest_seconds": 630,
                    "sync_zakura_apply_phase": 2,
                },
            },
        }
        text = watchdog.node_alert_text(fleet, row, "stalled", 630)
        self.assertIn("block applying 0", text)
        self.assertIn("apply operations 5 | apply in flight 5 | oldest apply seconds 630", text)
        self.assertIn("apply phase draining", text)


class Nu7DashboardContractTests(unittest.TestCase):
    def test_activation_dashboard_fixture_is_available(self):
        path = Path(__file__).parent / "testdata" / "nu7-dashboard-v1-sample.json"
        data = json.loads(path.read_text())
        self.assertIsNone(watchdog.nu7.failure(data, data["generatedAt"], 600))


class StallRecoveryTests(unittest.TestCase):
    """A stalled node must not be declared recovered at an unchanged height."""

    def setUp(self):
        self.posted: list[str] = []
        self._real_post = watchdog.post_slack
        watchdog.post_slack = lambda text, args: (self.posted.append(text), True)[1]

    def tearDown(self):
        watchdog.post_slack = self._real_post

    def fire_stall(self, bucket, key="fleet/node-a", height=4129396, now=1000.0):
        """Drive the alert past its threshold so it latches."""
        watchdog.update_alert_state(
            bucket, key, "stalled", now - 700.0, 600.0,
            "STALLED", "RECOVERED", now, False, make_args(), height,
        )

    def test_stall_alert_records_the_height_it_fired_at(self):
        bucket = {}
        self.fire_stall(bucket)
        self.assertEqual(len(self.posted), 1)
        entry = bucket["fleet/node-a"]
        self.assertTrue(entry["alerting"])
        self.assertEqual(entry["alert_height"], 4129396)

    def test_unchanged_height_does_not_clear_the_stall(self):
        bucket = {}
        self.fire_stall(bucket)
        self.posted.clear()

        # The dashboard restarted: its in-memory timer reset, so the condition
        # reads "ok" again -- but the node has not moved a single block.
        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 2000.0, 0.0,
            "STALLED", "RECOVERED", 2000.0, False, make_args(), 4129396,
        )
        self.assertEqual(self.posted, [], "posted a recovery at an unchanged height")
        self.assertTrue(bucket["fleet/node-a"]["alerting"], "alert should stay latched")
        self.assertEqual(bucket["fleet/node-a"]["alert_height"], 4129396)


    def test_repeated_timer_resets_never_clear_the_stall(self):
        bucket = {}
        self.fire_stall(bucket)
        self.posted.clear()
        # Five dashboard restarts, as happened on 2026-08-03.
        for cycle in range(5):
            watchdog.update_alert_state(
                bucket, "fleet/node-a", "ok", 2000.0 + cycle, 0.0,
                "STALLED", "RECOVERED", 2000.0 + cycle, False, make_args(), 4129396,
            )
        self.assertEqual(self.posted, [], "stall oscillated recovered/stalled")

    def test_forward_progress_clears_the_stall(self):
        bucket = {}
        self.fire_stall(bucket)
        self.posted.clear()

        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 3000.0, 0.0,
            "STALLED", "RECOVERED", 3000.0, False, make_args(), 4129397,
        )
        self.assertEqual(self.posted, ["RECOVERED"])
        self.assertFalse(bucket["fleet/node-a"]["alerting"])

    def test_missing_height_does_not_clear_the_stall(self):
        # The "starting" grace window reports ok with no usable height.
        bucket = {}
        self.fire_stall(bucket)
        self.posted.clear()
        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 3000.0, 0.0,
            "STALLED", "RECOVERED", 3000.0, False, make_args(), None,
        )
        self.assertEqual(self.posted, [])
        self.assertTrue(bucket["fleet/node-a"]["alerting"])

    def test_height_going_backwards_does_not_clear_the_stall(self):
        bucket = {}
        self.fire_stall(bucket)
        self.posted.clear()
        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 3000.0, 0.0,
            "STALLED", "RECOVERED", 3000.0, False, make_args(), 4000000,
        )
        self.assertEqual(self.posted, [])

    def test_a_node_resynced_from_a_lower_tip_can_still_recover(self):
        # Wiping and resyncing is a normal fix for a stuck node. Anchored at the
        # pre-stall tip the alert would stay latched for the whole resync and no
        # recovery would ever post, so the anchor follows the node down.
        bucket = {}
        self.fire_stall(bucket)
        self.posted.clear()

        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 3000.0, 0.0,
            "STALLED", "RECOVERED", 3000.0, False, make_args(), 5_000,
        )
        self.assertEqual(self.posted, [], "a lower tip is not forward progress")
        self.assertTrue(bucket["fleet/node-a"]["alerting"])
        self.assertEqual(bucket["fleet/node-a"]["alert_height"], 5_000)

        # It is now climbing again, so the recovery posts on the next sample.
        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 3600.0, 0.0,
            "STALLED", "RECOVERED", 3600.0, False, make_args(), 5_100,
        )
        self.assertEqual(self.posted, ["RECOVERED"])
        self.assertFalse(bucket["fleet/node-a"]["alerting"])

    def test_alert_height_is_backfilled_when_it_was_unknown_at_fire_time(self):
        # A row can alert without a usable height. With no anchor the latch has
        # nothing to compare against and the first reset timer clears it.
        bucket = {}
        self.fire_stall(bucket, height=None)
        self.assertEqual(len(self.posted), 1)
        self.assertIsNone(bucket["fleet/node-a"].get("alert_height"))
        self.posted.clear()

        watchdog.update_alert_state(
            bucket, "fleet/node-a", "stalled", 300.0, 600.0,
            "STALLED", "RECOVERED", 1100.0, False, make_args(), 4129396,
        )
        self.assertEqual(bucket["fleet/node-a"]["alert_height"], 4129396)

        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 2000.0, 0.0,
            "STALLED", "RECOVERED", 2000.0, False, make_args(), 4129396,
        )
        self.assertEqual(self.posted, [], "cleared at an unchanged height")
        self.assertTrue(bucket["fleet/node-a"]["alerting"])

    def test_down_alerts_still_recover_without_height_progress(self):
        # Only stalls are height-gated; a restarted node legitimately recovers
        # at whatever height it comes back on.
        bucket = {}
        watchdog.update_alert_state(
            bucket, "fleet/node-a", "down", 300.0, 600.0,
            "DOWN", "RECOVERED", 1000.0, False, make_args(), None,
        )
        self.assertEqual(self.posted, ["DOWN"])
        self.posted.clear()

        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 2000.0, 0.0,
            "DOWN", "RECOVERED", 2000.0, False, make_args(), 4129396,
        )
        self.assertEqual(self.posted, ["RECOVERED"])

    def test_stall_alert_height_survives_intermediate_cycles(self):
        bucket = {}
        self.fire_stall(bucket)
        self.posted.clear()
        # Still stalled on the next poll: the anchor must not be lost.
        watchdog.update_alert_state(
            bucket, "fleet/node-a", "stalled", 300.0, 600.0,
            "STALLED", "RECOVERED", 1100.0, False, make_args(), 4129396,
        )
        self.assertEqual(bucket["fleet/node-a"]["alert_height"], 4129396)
        watchdog.update_alert_state(
            bucket, "fleet/node-a", "ok", 2000.0, 0.0,
            "STALLED", "RECOVERED", 2000.0, False, make_args(), 4129396,
        )
        self.assertEqual(self.posted, [])


class StallDiagnosticTests(unittest.TestCase):
    def setUp(self):
        self.fleet = watchdog.Fleet(
            name="mainnet",
            url="http://dashboard.invalid/data",
            dashboard_url="http://dashboard.invalid/",
        )

    @staticmethod
    def diagnostics(**metrics):
        return {
            "last_poll": 1_000.0,
            "metrics_at": 999.0,
            "metrics_available": True,
            "metrics": metrics,
        }

    def test_node_alert_formats_atomic_pipeline_and_repair_metrics(self):
        row = {
            "name": "canada-0",
            "health": "stale",
            "height": 3_461_397,
            "headers": 3_461_900,
            "header_lag": 503,
            "peer_count": 7,
            "commit": "5c33befdfae0a9e047079c96b9254d9d894c3885",
            "version": "1.3.0-rc2",
            "detail": "height has not advanced within stale window",
            "alert_diagnostics": self.diagnostics(
                checkpoint_verified_height=3_461_397.0,
                sync_estimated_network_tip_height=3_461_901.0,
                sync_estimated_distance_to_tip=504.0,
                sync_block_applying=0.0,
                sync_block_best_header_tip_height=3_461_900.0,
                sync_block_verified_tip_height=3_461_397.0,
                sync_block_fill_stop=1.0,
                sync_block_outstanding=0.0,
                sync_block_missing_bodies=4_000.0,
                state_vct_root_stalled_height=3_461_398.0,
                sync_header_vct_repair_context_unavailable_total=5.0,
                sync_header_vct_repair_timed_out_total=2.0,
            ),
        }
        row["alert_diagnostics"].update({"health": "healthy", "height": 9_999_999})

        text = watchdog.node_alert_text(self.fleet, row, "stalled", 617.0)

        self.assertIn("health: stale - height: 3461397", text)
        self.assertIn("headers 3461900 | header lag 503 | peers 7", text)
        self.assertIn("checkpoint verified 3461397", text)
        self.assertIn("block applying 0", text)
        self.assertIn("block header tip 3461900", text)
        self.assertIn("block verified tip 3461397", text)
        self.assertIn("block fill stop 1", text)
        self.assertIn("block outstanding 0 | missing bodies 4000", text)
        self.assertIn("context unavailable 5 | timed out 2", text)
        self.assertNotIn("no supplier", text)

    def test_missing_diagnostics_do_not_hide_the_stall(self):
        row = {
            "name": "canada-0",
            "health": "stale",
            "height": 3_461_397,
            "detail": "height has not advanced within stale window",
        }

        text = watchdog.node_alert_text(self.fleet, row, "stalled", 617.0)

        self.assertIn("`canada-0` stalled", text)
        self.assertIn("metrics: absent from fleet snapshot", text)

    def test_due_alert_uses_one_fleet_request(self):
        posted = []
        instance = watchdog.Watchdog([self.fleet], make_args())
        snapshot = {
            "last_poll": 1_000.0,
            "rows": [
                {
                    "name": "canada-0",
                    "health": "stale",
                    "height": 3_461_397,
                    "block_hash": "aaaa",
                    "seconds_since_advanced": 700.0,
                    "alert_diagnostics": self.diagnostics(
                        sync_block_missing_bodies=4_000.0
                    ),
                }
            ],
        }

        with (
            patch.object(watchdog, "fetch_json", return_value=snapshot) as fetch,
            patch.object(watchdog.time, "time", return_value=1_000.0),
            patch.object(
                watchdog,
                "post_slack",
                side_effect=lambda text, _args: (posted.append(text), True)[1],
            ),
        ):
            instance.run_once({"nodes": {}, "fleets": {}, "shared_stalls": {}})

        fetch.assert_called_once_with(self.fleet.url, instance.args.request_timeout)
        self.assertEqual(len(posted), 1)
        self.assertIn("missing bodies 4000", posted[0])

    def test_diagnostic_rendering_is_bounded(self):
        fields = watchdog.STALL_PIPELINE_METRICS + watchdog.STALL_REPAIR_METRICS
        metrics = {
            name: float(index) for index, (_label, name) in enumerate(fields)
        }
        row = {
            "name": "node-a",
            "health": "stale",
            "height": 1,
            "detail": "stalled",
            "version": "x" * 10_000,
            "alert_diagnostics": self.diagnostics(**metrics),
        }

        text = watchdog.node_alert_text(self.fleet, row, "stalled", 700.0)

        self.assertLess(len(text), 2_000)
        self.assertNotIn("x" * 65, text)

    def test_node_detail_is_plain_text_and_bounded(self):
        detail = (
            "connection failed\n<!channel> *second_line* `command` "
            + "x" * 10_000
        )
        row = {
            "name": "node-a",
            "health": "down",
            "detail": detail,
        }

        text = watchdog.node_alert_text(self.fleet, row, "down", 700.0)
        detail_line = next(
            line for line in text.splitlines() if line.startswith("health:")
        )

        self.assertIn("connection failed", detail_line)
        self.assertIn("second＿line", detail_line)
        self.assertNotIn("<!channel>", detail_line)
        self.assertNotIn("*second_line*", detail_line)
        self.assertNotIn("`command`", detail_line)
        self.assertLessEqual(
            len(detail_line), watchdog.MAX_NODE_DETAIL_CHARS + 64
        )


class SlackPayloadTests(unittest.TestCase):
    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        @staticmethod
        def read():
            return b"ok"

    def posted_text(self, text, limit=watchdog.MAX_SLACK_MESSAGE_CHARS):
        with (
            patch.object(watchdog.slack, "MAX_SLACK_MESSAGE_CHARS", limit),
            patch.object(
                watchdog.urllib.request,
                "urlopen",
                return_value=self.Response(),
            ) as urlopen,
        ):
            posted = watchdog.post_slack_webhook(
                "https://hooks.slack.invalid/test", text, make_args()
            )

        self.assertTrue(posted)
        request = urlopen.call_args.args[0]
        return json.loads(request.data.decode("utf-8"))["text"]

    def test_webhook_payload_caps_the_final_message(self):
        text = "useful prefix\n" + "x" * (watchdog.MAX_SLACK_MESSAGE_CHARS * 2)
        posted_text = self.posted_text(text)

        self.assertLessEqual(len(posted_text), watchdog.MAX_SLACK_MESSAGE_CHARS)
        self.assertTrue(posted_text.startswith("useful prefix\n"))
        self.assertIn(watchdog.SLACK_TRUNCATION_MARKER, posted_text)

    def test_truncated_node_alert_keeps_incident_and_dashboard(self):
        fields = watchdog.STALL_PIPELINE_METRICS + watchdog.STALL_REPAIR_METRICS
        metrics = {name: 1e308 for _label, name in fields}
        fleet = watchdog.Fleet(
            name="mainnet",
            url="http://source.invalid/data",
            dashboard_url="http://dashboard.invalid/",
        )
        row = {
            "name": "node-" + "n" * 10_000,
            "health": "stale",
            "height": "9" * 10_000,
            "detail": "probe failed " + "d" * 10_000,
            "alert_diagnostics": StallDiagnosticTests.diagnostics(**metrics),
        }

        alert = watchdog.node_alert_text(fleet, row, "stalled", 700.0)
        posted_text = self.posted_text(alert, limit=1_200)

        self.assertLessEqual(len(posted_text), 1_200)
        self.assertTrue(
            posted_text.startswith(":rotating_light: *Zakura mainnet* - `node-")
        )
        self.assertIn("stalled for 11m 40s", posted_text.splitlines()[0])
        self.assertIn(watchdog.SLACK_TRUNCATION_MARKER, posted_text)
        self.assertTrue(posted_text.endswith("dashboard: http://dashboard.invalid/"))
        self.assertNotIn("n" * (watchdog.MAX_ALERT_NAME_CHARS + 1), posted_text)

    def test_truncated_shared_alert_keeps_full_incident_and_dashboard(self):
        fields = watchdog.STALL_PIPELINE_METRICS + watchdog.STALL_REPAIR_METRICS
        metrics = {name: 1e308 for _label, name in fields}
        fleet = watchdog.Fleet(
            name="mainnet",
            url="http://source.invalid/data",
            dashboard_url="http://dashboard.invalid/",
        )
        rows = [
            {
                "name": f"node-{index}",
                "height": 100,
                "alert_diagnostics": StallDiagnosticTests.diagnostics(**metrics),
            }
            for index in range(watchdog.MAX_SHARED_DIAGNOSTIC_ROWS)
        ]

        alert = watchdog.shared_stall_alert_text(
            fleet,
            100,
            "g" * 10_000,
            len(rows),
            1_900.0,
            rows,
        )
        posted_text = self.posted_text(alert, limit=512)

        self.assertLessEqual(len(posted_text), 512)
        self.assertEqual(
            posted_text.splitlines()[:3],
            [
                ":rotating_light: *Zakura mainnet* observed tip has not advanced for 31m 40s",
                "8 nodes agree at height 100",
                "tip hash: invalid (" + "g" * watchdog.MAX_BLOCK_HASH_CHARS + ")",
            ],
        )
        self.assertIn(watchdog.SLACK_TRUNCATION_MARKER, posted_text)
        self.assertTrue(posted_text.endswith("dashboard: http://dashboard.invalid/"))

    def test_duplicate_owner_recovery_bounds_and_sanitizes_identities(self):
        fleet = watchdog.Fleet(
            name="<!channel>" + "f" * 10_000,
            url="http://source.invalid/data",
            dashboard_url="http://dashboard.invalid/",
        )

        text = watchdog.duplicate_stall_recovery_text(
            fleet,
            "<duplicate>" + "d" * 10_000,
            "`owner`" + "o" * 10_000,
            "9" * 10_000,
        )
        posted_text = self.posted_text(text)

        self.assertLessEqual(len(posted_text), watchdog.MAX_SLACK_MESSAGE_CHARS)
        self.assertNotIn("<!channel>", posted_text)
        self.assertNotIn("<duplicate>", posted_text)
        self.assertNotIn("`owner`", posted_text)
        self.assertNotIn("f" * (watchdog.MAX_ALERT_NAME_CHARS + 1), posted_text)
        self.assertNotIn("d" * (watchdog.MAX_ALERT_NAME_CHARS + 1), posted_text)
        self.assertNotIn("o" * (watchdog.MAX_ALERT_NAME_CHARS + 1), posted_text)
        self.assertIn("height: -", posted_text)
        self.assertTrue(posted_text.endswith("dashboard: http://dashboard.invalid/"))


class FleetSnapshotTests(unittest.TestCase):
    NOW = 2_000.0

    def setUp(self):
        self.posted: list[str] = []
        self.fleet = watchdog.Fleet(
            name="testnet",
            url="http://dashboard.invalid/data",
            dashboard_url="http://dashboard.invalid/",
        )
        self.instance = watchdog.Watchdog([self.fleet], make_args())

    @staticmethod
    def state():
        return {
            "version": watchdog.STATE_VERSION,
            "nodes": {},
            "fleets": {},
            "shared_stalls": {},
        }

    @staticmethod
    def healthy_row():
        return {
            "name": "node-a",
            "health": "healthy",
            "height": 100,
            "block_hash": "aaaa",
            "seconds_since_advanced": 1.0,
        }

    def run_snapshot(self, snapshot, state=None):
        if state is None:
            state = self.state()
        with (
            patch.object(watchdog, "fetch_json", return_value=snapshot),
            patch.object(watchdog.time, "time", return_value=self.NOW),
            patch.object(
                watchdog,
                "post_slack",
                side_effect=lambda text, _args: (self.posted.append(text), True)[1],
            ),
        ):
            self.instance.run_once(state)
        return state

    def test_stale_snapshot_alerts_from_the_last_successful_poll(self):
        state = self.run_snapshot(
            {
                "last_poll": self.NOW - 600.0,
                "rows": [self.healthy_row()],
            }
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("dashboard unavailable for 10m", self.posted[0])
        self.assertIn("snapshot is stale", self.posted[0])
        self.assertTrue(state["fleets"]["testnet"]["alerting"])
        self.assertEqual(state["nodes"], {})
        self.assertEqual(state["shared_stalls"], {})

    def test_stale_snapshot_keeps_the_earliest_fleet_failure_time(self):
        state = self.state()
        state["fleets"]["testnet"] = {
            "condition": "unreachable",
            "bad_since": self.NOW - 100.0,
            "alerting": False,
        }

        self.run_snapshot(
            {
                "last_poll": self.NOW - 600.0,
                "rows": [self.healthy_row()],
            },
            state,
        )

        self.assertEqual(len(self.posted), 1)
        self.assertEqual(state["fleets"]["testnet"]["bad_since"], self.NOW - 600.0)

    def test_malformed_or_empty_rows_start_a_fleet_failure(self):
        duplicate = self.healthy_row()
        for rows in (
            None,
            [],
            ["not an object"],
            [{"health": "healthy"}],
            [duplicate, dict(duplicate)],
        ):
            with self.subTest(rows=rows):
                state = self.run_snapshot({"last_poll": self.NOW, "rows": rows})
                self.assertEqual(
                    state["fleets"]["testnet"]["condition"], "unreachable"
                )
                self.assertFalse(state["fleets"]["testnet"]["alerting"])
                self.assertEqual(state["nodes"], {})

    def test_invalid_last_poll_starts_a_fleet_failure(self):
        for last_poll in (None, float("nan"), float("inf"), True):
            with self.subTest(last_poll=last_poll):
                state = self.run_snapshot(
                    {"last_poll": last_poll, "rows": [self.healthy_row()]}
                )
                self.assertEqual(
                    state["fleets"]["testnet"]["condition"], "unreachable"
                )
                self.assertEqual(state["nodes"], {})

    def test_older_snapshot_without_last_poll_remains_compatible(self):
        state = self.run_snapshot({"rows": [self.healthy_row()]})

        self.assertEqual(state["fleets"]["testnet"]["condition"], "ok")
        self.assertEqual(state["nodes"]["testnet/node-a"]["condition"], "ok")


class WatchdogFixture:
    NOW = 2_000.0

    def setUp(self):
        self.posted: list[str] = []
        self._real_post = watchdog.post_slack
        watchdog.post_slack = lambda text, args: (self.posted.append(text), True)[1]
        self.fleet = watchdog.Fleet(
            name="testnet",
            url="http://dashboard.invalid/data",
            dashboard_url="http://dashboard.invalid/",
        )
        self.args = make_args()
        self.instance = watchdog.Watchdog([self.fleet], self.args)
        self.state = {
            "version": watchdog.STATE_VERSION,
            "nodes": {},
            "fleets": {},
            "shared_stalls": {},
        }

    def tearDown(self):
        watchdog.post_slack = self._real_post

    @staticmethod
    def row(
        name,
        height,
        seconds_since_advanced,
        health="stale",
        block_hash="00aa",
    ):
        return {
            "name": name,
            "height": height,
            "block_hash": block_hash,
            "health": health,
            "detail": "height has not advanced within stale window",
            "seconds_since_advanced": seconds_since_advanced,
        }

    def run_snapshot(self, rows, now=None):
        snapshot = {"rows": rows}
        with (
            patch.object(watchdog, "fetch_json", return_value=snapshot),
            patch.object(watchdog.time, "time", return_value=now or self.NOW),
        ):
            self.instance.run_once(self.state)


class FleetBurstTests(WatchdogFixture, unittest.TestCase):
    NAMES = [
        "archive-vct-off", "asia-0", "asia-pacific-0", "asia-south-0",
        "canada-0", "europe-central-0", "europe-west-0", "us-0",
        "us-east-0", "us-west-0", "zcashd-compat", "zakura-compat",
    ]
    HEIGHT = 3_473_559

    def agreed(self, age=542, height=None):
        health = "healthy" if age < 300 else "stale"
        return [self.row(name, height or self.HEIGHT, age, health) for name in self.NAMES]

    def arriving(self, elapsed=60, distance=1):
        rows = self.agreed(542 + elapsed)
        rows[-1] = self.row("zakura-compat", self.HEIGHT + distance, 5, "healthy", "00bb")
        rows[-1]["ancestor_hashes"] = {str(distance): "00aa"}
        if distance == 1:
            rows[-1]["previous_hash"] = "00aa"
        return rows

    def test_natural_gap_and_staggered_arrival_send_nothing(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(), now=self.NOW + 60)
        self.assertEqual(len(self.state["propagation"]["testnet"]), 11)
        self.run_snapshot(self.agreed(5, self.HEIGHT + 2), now=self.NOW + 120)
        self.assertEqual(self.posted, [])
        self.assertEqual(self.state["propagation"]["testnet"], {})

    def test_shared_warning_does_not_prevent_propagation_grace(self):
        self.run_snapshot(self.agreed(1801))
        self.assertEqual(len(self.posted), 1)
        self.assertIn("12 nodes agree", self.posted[0])
        self.run_snapshot(self.arriving(1320), now=self.NOW + 60)
        self.assertEqual(len(self.posted), 2)
        self.assertIn("shared stall cleared", self.posted[1])
        self.assertNotIn("` stalled", self.posted[1])
        self.run_snapshot(self.agreed(5, self.HEIGHT + 2), now=self.NOW + 120)
        self.assertEqual(len(self.posted), 2)

    def test_shared_warning_grace_still_expires_for_stuck_followers(self):
        self.run_snapshot(self.agreed(1801))
        self.run_snapshot(self.arriving(1320), now=self.NOW + 60)
        self.run_snapshot(self.arriving(1440, 2), now=self.NOW + 180)
        self.assertEqual(len(self.posted), 3)
        self.assertEqual(self.posted[2].count("` stalled"), 11)

    def test_unclassified_gap_batches_all_eleven_alerts_and_recoveries(self):
        for missing_hash in (False, True):
            with self.subTest(missing_hash=missing_hash):
                self.state = {}
                self.posted.clear()
                rows = self.arriving()
                if missing_hash:
                    rows[-1] = self.row("zakura-compat", self.HEIGHT, 5, "healthy", "")
                self.run_snapshot(rows)
                self.assertEqual(len(self.posted), 1)
                for name in self.NAMES[:-1]:
                    self.assertIn(f"`{name}` stalled", self.posted[0])
                    self.assertTrue(self.state["nodes"][f"testnet/{name}"]["alerting"])
                self.run_snapshot(self.agreed(5, self.HEIGHT + 2), now=self.NOW + 60)
                self.assertEqual(len(self.posted), 2)
                for name in self.NAMES[:-1]:
                    self.assertIn(f"`{name}` recovered from stalled", self.posted[1])

    def test_persistent_lag_alerts_after_two_minutes_despite_more_blocks_and_restart(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(), now=self.NOW + 60)
        self.state = json.loads(json.dumps(self.state))
        self.instance = watchdog.Watchdog([self.fleet], self.args)
        self.run_snapshot(self.arriving(179, 2), now=self.NOW + 179)
        self.assertEqual(self.posted, [])
        self.run_snapshot(self.arriving(180, 2), now=self.NOW + 180)
        self.assertEqual(len(self.posted), 1)
        for name in self.NAMES[:-1]:
            self.assertIn(f"`{name}` stalled", self.posted[0])
        self.run_snapshot(self.arriving(240, 5), now=self.NOW + 240)
        self.assertEqual(len(self.posted), 1)

    def sparse_arriving(self, elapsed, distance):
        def block_hash(offset):
            return {0: "00aa", 1: "00bb"}.get(offset, f"{offset + 1_000_000:064x}")

        rows = self.arriving(elapsed, distance)
        rows[-1]["block_hash"] = block_hash(distance)
        rows[-1]["previous_hash"] = block_hash(distance - 1)
        rows[-1]["ancestor_hashes"] = {
            str(depth): block_hash(distance - depth) for depth in (1, 2, 5, 10, 32)
        }
        return rows

    def test_sparse_depths_preserve_established_grace_without_extending_it(self):
        for distance in (3, 4, 6, 8, 33):
            with self.subTest(distance=distance):
                self.state = {}
                self.posted.clear()
                self.run_snapshot(self.agreed())
                self.run_snapshot(self.arriving(), now=self.NOW + 60)
                self.state = json.loads(json.dumps(self.state))
                self.instance = watchdog.Watchdog([self.fleet], self.args)
                self.run_snapshot(self.sparse_arriving(90, distance), now=self.NOW + 90)
                self.assertEqual(self.posted, [])
                self.run_snapshot(self.sparse_arriving(180, distance), now=self.NOW + 180)
                self.assertEqual(len(self.posted), 1)
                self.assertEqual(self.posted[0].count("` stalled"), 11)

    def test_cached_reference_hash_conflict_cancels_grace_at_unsampled_depth(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(), now=self.NOW + 60)
        rows = self.sparse_arriving(90, 3)
        rows[-1]["ancestor_hashes"]["2"] = "ffff"
        self.run_snapshot(rows, now=self.NOW + 90)
        self.assertEqual(len(self.posted), 1)
        self.assertEqual(self.state["propagation"]["testnet"], {})

    def test_only_positively_linked_reference_tips_are_retained(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(), now=self.NOW + 60)
        for elapsed, distance, retained_distance in ((75, 3, 3), (90, 7, 3), (105, 8, 8)):
            self.run_snapshot(self.sparse_arriving(elapsed, distance), now=self.NOW + elapsed)
            entry = self.state["propagation"]["testnet"]["us-east-0"]
            self.assertEqual(entry["references"]["zakura-compat"]["height"],
                             self.HEIGHT + retained_distance)
            self.assertEqual(entry["since"], self.NOW + 60)
        self.assertEqual(self.posted, [])

    def test_reference_rollback_cancels_grace(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(), now=self.NOW + 60)
        self.run_snapshot(self.sparse_arriving(75, 3), now=self.NOW + 75)
        self.run_snapshot(self.sparse_arriving(90, 2), now=self.NOW + 90)
        self.assertEqual(len(self.posted), 1)
        self.assertEqual(self.state["propagation"]["testnet"], {})

    def test_unknown_initial_ancestry_uses_batched_fallback(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.sparse_arriving(60, 3), now=self.NOW + 60)
        self.assertEqual(len(self.posted), 1)
        self.assertEqual(self.posted[0].count("` stalled"), 11)
        self.assertEqual(self.state["propagation"]["testnet"], {})

    def test_sparse_catchup_does_not_create_stall_or_recovery_messages(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(), now=self.NOW + 60)
        self.run_snapshot(self.sparse_arriving(90, 4), now=self.NOW + 90)
        self.run_snapshot(self.agreed(5, self.HEIGHT + 4), now=self.NOW + 120)
        self.assertEqual(self.posted, [])

    def test_incomplete_data_or_conflicting_hash_cancels_grace(self):
        for field, value in (("block_hash", "ffff"), ("height", None), ("seconds_since_advanced", None)):
            with self.subTest(field=field):
                self.state = {}
                self.posted.clear()
                self.run_snapshot(self.agreed())
                self.run_snapshot(self.arriving(), now=self.NOW + 60)
                rows = self.arriving(90)
                rows[0][field] = value
                self.run_snapshot(rows, now=self.NOW + 90)
                self.assertEqual(len(self.posted), 1)
                self.assertIn("`us-east-0` stalled", self.posted[0])
                self.assertEqual(self.state["propagation"]["testnet"], {})

    def test_unproven_extension_does_not_grant_grace(self):
        self.run_snapshot(self.agreed())
        rows = self.arriving()
        rows[-1].pop("previous_hash")
        rows[-1]["ancestor_hashes"] = {"1": "ffff"}
        self.run_snapshot(rows, now=self.NOW + 60)
        self.assertEqual(len(self.posted), 1)

    def test_down_deadline_is_preserved_during_propagation(self):
        down = self.row("offline", None, None, "rpc_error", "")
        self.run_snapshot(self.agreed() + [down], now=self.NOW - 540)
        self.run_snapshot(self.agreed() + [down])
        self.run_snapshot(self.arriving() + [down], now=self.NOW + 60)
        self.assertEqual(len(self.posted), 1)
        self.assertIn("`offline` down for 10m", self.posted[0])
        self.assertNotIn("`us-east-0` stalled", self.posted[0])

    def test_long_shared_gap_still_warns_and_recovers_once(self):
        self.run_snapshot(self.agreed(1801))
        self.assertEqual(len(self.posted), 1)
        self.assertIn("12 nodes agree", self.posted[0])
        self.run_snapshot(self.agreed(5, self.HEIGHT + 1), now=self.NOW + 60)
        self.assertEqual(len(self.posted), 2)
        self.assertIn("shared stall cleared", self.posted[1])

    def test_failed_batch_retries_after_reload_without_committing_delivery(self):
        watchdog.post_slack = lambda text, args: (self.posted.append(text), False)[1]
        self.run_snapshot(self.arriving())
        self.assertEqual(self.state["nodes"], {})
        pending = copy.deepcopy(self.state["pending_delivery"])
        self.state = json.loads(json.dumps(self.state))
        self.instance = watchdog.Watchdog([self.fleet], self.args)
        watchdog.post_slack = lambda text, args: (self.posted.append(text), True)[1]
        self.run_snapshot(self.arriving(120), now=self.NOW + 60)
        self.assertEqual(self.posted[0], self.posted[1])
        self.assertEqual(self.posted[1], pending["testnet"]["messages"][0])
        self.assertFalse(self.state["pending_delivery"])
        self.assertTrue(self.state["nodes"]["testnet/us-east-0"]["alerting"])
        self.run_snapshot(self.arriving(180), now=self.NOW + 120)
        self.assertEqual(len(self.posted), 2)

    def test_recovery_and_new_failure_are_observed_while_delivery_is_pending(self):
        watchdog.post_slack = lambda text, args: False
        self.run_snapshot(self.arriving())
        down = self.row("offline", None, None, "rpc_error", "")
        self.run_snapshot(self.agreed(5, self.HEIGHT + 1) + [down], now=self.NOW + 60)
        self.run_snapshot(self.agreed(5, self.HEIGHT + 2) + [down], now=self.NOW + 660)
        pending = self.state["pending_delivery"]["testnet"]
        self.assertEqual(len(pending["messages"]), 3)
        self.assertIn("`us-east-0` recovered", pending["messages"][1])
        self.assertIn("`offline` down for 10m", pending["messages"][2])
        watchdog.post_slack = lambda text, args: (self.posted.append(text), True)[1]
        for elapsed in (720, 780, 840):
            self.run_snapshot(self.agreed(5, self.HEIGHT + 2) + [down], now=self.NOW + elapsed)
        self.assertEqual(len(self.posted), 3)
        self.assertFalse(self.state["pending_delivery"])
        self.assertTrue(self.state["nodes"]["testnet/offline"]["alerting"])
        self.assertFalse(self.state["nodes"]["testnet/us-east-0"]["alerting"])

    def test_large_batch_preserves_each_node_and_delivers_one_chunk_per_poll(self):
        rows = [self.row(f"node-{i:04}-" + "n" * 100, 100 + i, 601) for i in range(250)]
        self.run_snapshot(rows)
        self.assertEqual(len(self.posted), 1)
        self.assertTrue(self.state["pending_delivery"])
        for i in range(1, 20):
            if not self.state["pending_delivery"]:
                break
            before = len(self.posted)
            self.run_snapshot(rows, now=self.NOW + i * 60)
            self.assertEqual(len(self.posted), before + 1)
        self.assertFalse(self.state["pending_delivery"])
        for row in rows:
            self.assertEqual(sum(f"`{row['name']}` stalled" in message for message in self.posted), 1)
        self.assertTrue(all(len(message) <= watchdog.MAX_SLACK_MESSAGE_CHARS for message in self.posted))

    def test_decision_history_is_bounded_and_explains_rejected_grouping(self):
        for i in range(40):
            rows = self.arriving() if i % 2 else self.agreed()
            self.run_snapshot(rows, now=self.NOW + i * 60)
        history = self.state["decisions"]["testnet"]
        self.assertEqual(len(history), watchdog.MAX_DECISION_HISTORY)
        self.assertEqual(history[-1]["decision"]["reason"], "no strict majority at highest tip")
        self.assertEqual(history[-1]["rows"][-1]["height"], self.HEIGHT + 1)

    def test_unrelated_higher_tip_cancels_existing_grace(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(), now=self.NOW + 60)
        rows = self.arriving(90)
        rows.append(self.row("unrelated", self.HEIGHT + 2, 5, "healthy", "ffff"))
        self.run_snapshot(rows, now=self.NOW + 90)
        self.assertEqual(len(self.posted), 1)
        self.assertIn("`us-east-0` stalled", self.posted[0])
        self.assertEqual(self.state["propagation"]["testnet"], {})

    def test_stale_shared_observation_does_not_grant_grace(self):
        self.run_snapshot(self.agreed())
        self.run_snapshot(self.arriving(180), now=self.NOW + 180)
        self.assertEqual(len(self.posted), 1)
        self.assertIn("`us-east-0` stalled", self.posted[0])

    def test_partial_batch_failure_and_restart_do_not_repeat_acknowledged_chunk(self):
        rows = [self.row(f"node-{i:04}-" + "n" * 100, 100 + i, 601) for i in range(250)]
        self.run_snapshot(rows)
        acknowledged = self.posted[0]
        watchdog.post_slack = lambda text, args: (self.posted.append(text), False)[1]
        self.run_snapshot(rows, now=self.NOW + 60)
        failed = self.posted[-1]
        self.assertNotEqual(acknowledged, failed)
        self.state = json.loads(json.dumps(self.state))
        self.instance = watchdog.Watchdog([self.fleet], self.args)
        watchdog.post_slack = lambda text, args: (self.posted.append(text), True)[1]
        self.run_snapshot(rows, now=self.NOW + 120)
        self.assertEqual(self.posted[-1], failed)
        self.assertEqual(self.posted.count(acknowledged), 1)

    def test_pending_delivery_and_acknowledgement_are_checkpointed(self):
        saved = []
        self.instance.checkpoint = lambda state: saved.append(copy.deepcopy(state))

        def accept(text, args):
            self.assertTrue(saved[-1]["pending_delivery"])
            self.assertFalse(saved[-1]["nodes"])
            return True

        watchdog.post_slack = accept
        self.run_snapshot(self.arriving())
        self.assertEqual(len(saved), 2)
        self.assertFalse(saved[-1]["pending_delivery"])
        self.assertTrue(saved[-1]["nodes"]["testnet/us-east-0"]["alerting"])

    def test_pending_batch_survives_real_state_file_reload(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            checkpoint = lambda state: watchdog.save_state(path, state)
            self.instance = watchdog.Watchdog([self.fleet], self.args, checkpoint=checkpoint)
            watchdog.post_slack = lambda text, args: False
            self.run_snapshot(self.arriving())
            self.state = watchdog.load_state(path)
            self.assertTrue(self.state["pending_delivery"])
            self.assertEqual(self.state["nodes"], {})
            self.instance = watchdog.Watchdog([self.fleet], self.args, checkpoint=checkpoint)
            watchdog.post_slack = lambda text, args: (self.posted.append(text), True)[1]
            self.run_snapshot(self.arriving(120), now=self.NOW + 60)
            restored = watchdog.load_state(path)
            self.assertFalse(restored["pending_delivery"])
            self.assertTrue(restored["nodes"]["testnet/us-east-0"]["alerting"])
            self.assertEqual(len(self.posted), 1)

    def test_checkpoint_failure_prevents_sending(self):
        def fail(state):
            raise OSError("disk full")

        self.instance.checkpoint = fail
        with self.assertRaisesRegex(OSError, "disk full"):
            self.run_snapshot(self.arriving())
        self.assertEqual(self.posted, [])
        self.assertTrue(self.state["pending_delivery"])
        self.assertEqual(self.state["nodes"], {})

    def test_one_fleets_failure_does_not_block_or_overwrite_another_fleet(self):
        other = watchdog.Fleet("mainnet", "http://mainnet.invalid/data", "http://mainnet.invalid/")
        self.instance = watchdog.Watchdog([self.fleet, other], self.args)
        watchdog.post_slack = lambda text, args: "*Zakura testnet*" not in text
        self.run_snapshot(self.arriving())
        self.assertIn("testnet", self.state["pending_delivery"])
        self.assertNotIn("mainnet", self.state["pending_delivery"])
        self.assertTrue(self.state["nodes"]["mainnet/us-east-0"]["alerting"])
        watchdog.post_slack = lambda text, args: True
        self.run_snapshot(self.arriving(120), now=self.NOW + 60)
        self.assertTrue(self.state["nodes"]["testnet/us-east-0"]["alerting"])
        self.assertTrue(self.state["nodes"]["mainnet/us-east-0"]["alerting"])
        self.assertFalse(self.state["pending_delivery"])

    def test_deployment_suppression_defers_pending_delivery(self):
        watchdog.post_slack = lambda text, args: False
        self.run_snapshot(self.arriving())
        watchdog.post_slack = lambda text, args: (self.posted.append(text), True)[1]
        with patch.object(watchdog, "suppression_until", return_value=self.NOW + 120):
            self.run_snapshot(self.arriving(120), now=self.NOW + 60)
        self.assertEqual(self.posted, [])
        self.assertTrue(self.state["pending_delivery"])
        self.run_snapshot(self.arriving(180), now=self.NOW + 120)
        self.assertEqual(len(self.posted), 1)

    def test_sidecar_warmup_delays_only_the_warmup_alert(self):
        down = self.row("zcashd-compat", None, None, "rpc_error", "")
        warming = dict(down, rpc_warmup=True)
        self.run_snapshot([warming])
        self.run_snapshot([warming], now=self.NOW + 899)
        self.assertEqual(self.posted, [])
        self.run_snapshot([warming], now=self.NOW + 900)
        self.assertEqual(len(self.posted), 1)
        self.run_snapshot([self.row("zcashd-compat", self.HEIGHT, 0, "healthy")],
                          now=self.NOW + 901)
        self.assertEqual(len(self.posted), 2)
        self.run_snapshot([warming], now=self.NOW + 1000)
        self.run_snapshot([down], now=self.NOW + 1600)
        self.assertEqual(len(self.posted), 3)

    def test_compat_sidecar_alert_resumes_after_deploy_cleanup_or_expiry(self):
        down = self.row("zcashd-compat", None, None, "rpc_error", "")
        recovered = self.row("zcashd-compat", self.HEIGHT, 0, "healthy")
        expires_at = self.NOW + 1200
        for outcome in ("recovered", "still down", "runner lost"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as directory:
                self.state = {}
                self.posted.clear()
                marker = Path(directory) / "deploy-suppressed-until"
                marker.write_text(f"{int(expires_at)}\n")
                self.args.suppression_file = marker
                self.run_snapshot([down])

                # The deployment restarts the watchdog while the sidecar is down.
                self.instance = watchdog.Watchdog([self.fleet], self.args)
                self.run_snapshot([down], now=self.NOW + 600)
                self.assertEqual(self.posted, [])

                if outcome == "runner lost":
                    self.run_snapshot([down], now=expires_at)
                elif outcome == "still down":
                    marker.unlink()
                    self.run_snapshot([down], now=self.NOW + 660)
                else:
                    self.run_snapshot([recovered], now=self.NOW + 660)
                    marker.unlink()
                    self.run_snapshot([recovered], now=self.NOW + 720)

                if outcome == "recovered":
                    self.assertEqual(self.posted, [])
                else:
                    self.assertEqual(len(self.posted), 1)
                    self.assertIn("`zcashd-compat` down", self.posted[0])

    def test_loopback_webhook_receives_one_payload_for_each_eleven_node_transition(self):
        payloads = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                payloads.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        watchdog.post_slack = self._real_post
        self.args.dry_run = False
        try:
            with patch.dict(
                watchdog.os.environ,
                {"SLACK_WEB_HOOK": f"http://127.0.0.1:{server.server_port}/"},
            ):
                self.run_snapshot(self.arriving())
                self.run_snapshot(self.agreed(5, self.HEIGHT + 2), now=self.NOW + 60)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[0]["text"].count("stalled for 10m 2s"), 11)
        self.assertEqual(payloads[1]["text"].count("recovered from stalled"), 11)
        self.assertFalse(self.state["pending_delivery"])


class SharedStallTests(WatchdogFixture, unittest.TestCase):
    def test_matching_height_and_hash_posts_one_fleet_alert(self):
        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 1_817),
                self.row("node-b", 4_302_737, 1_816),
                self.row("node-c", 4_302_737, 1_803),
            ]
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("3 nodes agree at height 4302737", self.posted[0])
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertTrue(
            all(not entry["alerting"] for entry in self.state["nodes"].values())
        )

    def test_shared_alert_lists_only_participating_nodes(self):
        node_a = self.row("node-a", 4_302_737, 1_817)
        node_b = self.row("node-b", 4_302_737, 1_816)
        for row in (node_a, node_b):
            row["alert_diagnostics"] = StallDiagnosticTests.diagnostics(
                checkpoint_verified_height=4_302_737.0
            )
        down = self.row("down-node", 7, 1_900, health="down", block_hash="bbbb")

        self.run_snapshot([down, node_a, node_b])

        self.assertEqual(len(self.posted), 1)
        self.assertIn("- node-a:", self.posted[0])
        self.assertIn("- node-b:", self.posted[0])
        self.assertNotIn("- down-node:", self.posted[0])

    def test_shared_alert_limits_rendered_participants(self):
        rows = [
            {
                **self.row(f"node-{index:02}", 100, 1_900, block_hash="aaaa"),
                "alert_diagnostics": StallDiagnosticTests.diagnostics(
                    sync_block_missing_bodies=4_000.0,
                    state_vct_root_stalled_height=101.0,
                    state_vct_root_retry_count=3.0,
                    state_vct_aux_sweep_frontier_height=99.0,
                    sync_header_vct_repair_context_unavailable_total=2.0,
                    sync_header_vct_repair_timed_out_total=1.0,
                    sync_header_vct_repair_resource_stalled_total=0.0,
                ),
            }
            for index in range(12)
        ]

        text = watchdog.shared_stall_alert_text(
            self.fleet, 100, "aaaa", len(rows), 1_900.0, rows
        )

        self.assertEqual(
            sum(line.startswith("- node-") for line in text.splitlines()),
            watchdog.MAX_SHARED_DIAGNOSTIC_ROWS,
        )
        self.assertIn("- 4 more participating nodes not shown", text)
        self.assertEqual(text.count("metrics ok"), watchdog.MAX_SHARED_DIAGNOSTIC_ROWS)
        self.assertIn("vct stalled 101 | vct retries 3 | sweep 99", text)
        self.assertIn("repair unavailable 2 | repair timed out 1", text)
        self.assertLess(len(text), 3_000)

    def test_shared_alert_marks_unavailable_and_absent_metrics(self):
        unavailable = self.row("node-a", 100, 1_900, block_hash="aaaa")
        unavailable["alert_diagnostics"] = {
            "last_poll": 1_000.0,
            "metrics_at": None,
            "metrics_available": False,
            "metrics": {},
        }
        absent = self.row("node-b", 100, 1_900, block_hash="aaaa")

        text = watchdog.shared_stall_alert_text(
            self.fleet, 100, "aaaa", 2, 1_900.0, [unavailable, absent]
        )

        self.assertIn("- node-a: height 100 | metrics unavailable", text)
        self.assertIn("- node-b: height 100 | metrics absent", text)

    def test_short_common_idle_does_not_alert(self):
        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 617),
                self.row("node-b", 4_302_737, 616),
                self.row("node-c", 4_302_737, 603),
            ]
        )

        self.assertEqual(self.posted, [])
        self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_long_block_with_resyncing_nodes_does_not_page_tip_followers(self):
        # Model the nine-node burst seen at 3470914, with three separate resyncs.
        followers = [self.row(f"tip-{i}", 3_470_914, 602) for i in range(9)]
        resyncs = [
            self.row(f"resync-{i}", 3_450_000 + i, 5, "healthy")
            for i in range(3)
        ]
        self.run_snapshot(followers + resyncs)
        self.assertEqual(self.posted, [])

        self.run_snapshot(
            [self.row(row["name"], 3_470_915, 5, "healthy") for row in followers]
            + resyncs,
            now=self.NOW + 180,
        )
        self.assertEqual(self.posted, [])

    def test_majority_gap_keeps_lagging_node_alert_and_eventual_shared_warning(self):
        for elapsed in (0, 600, 1200, 1260):
            self.run_snapshot(
                [
                    self.row("node-a", 100, 600 + elapsed),
                    self.row("node-b", 100, 600 + elapsed),
                    self.row("laggard", 90, 900 + elapsed),
                ],
                now=self.NOW + elapsed,
            )
            expected_count = 1 if elapsed < 1200 else 2
            self.assertEqual(len(self.posted), expected_count)
            self.assertTrue(self.state["nodes"]["testnet/laggard"]["alerting"])

        self.assertIn("`laggard` stalled", self.posted[0])
        self.assertIn("2 nodes agree at height 100", self.posted[1])
        self.assertNotIn("- laggard:", self.posted[1])
        self.assertIn("does not rule out a shared sync failure", self.posted[1])
        self.posted.clear()
        self.run_snapshot(
            [
                self.row("node-a", 101, 5, "healthy"),
                self.row("node-b", 101, 5, "healthy"),
                self.row("laggard", 90, 2220),
            ],
            now=self.NOW + 1320,
        )
        self.assertEqual(len(self.posted), 1)
        self.assertIn("network height advanced", self.posted[0])
        self.assertTrue(self.state["nodes"]["testnet/laggard"]["alerting"])

    def test_one_higher_reference_prevents_suppression_of_stuck_majority(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 601),
                self.row("node-b", 100, 601),
                self.row("reference", 101, 5, "healthy"),
            ]
        )
        self.assertEqual(len(self.posted), 1)
        for name in ("node-a", "node-b"):
            self.assertTrue(self.state["nodes"][f"testnet/{name}"]["alerting"])

    def test_equal_sized_height_groups_keep_all_individual_alerts(self):
        self.run_snapshot(
            [self.row(f"node-{i}", 100 + i // 2, 601) for i in range(4)]
        )
        self.assertEqual(len(self.posted), 1)
        self.assertTrue(all(entry["alerting"] for entry in self.state["nodes"].values()))

    def test_conflicting_highest_hash_prevents_majority_suppression(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 601),
                self.row("node-b", 100, 601),
                self.row("fork", 100, 601, block_hash="bbbb"),
            ]
        )
        self.assertEqual(len(self.posted), 1)
        self.assertTrue(all(entry["alerting"] for entry in self.state["nodes"].values()))

    def test_incomplete_laggard_observation_prevents_majority_suppression(self):
        for field in ("height", "block_hash", "seconds_since_advanced"):
            with self.subTest(field=field):
                self.state = {}
                self.posted.clear()
                laggard = self.row("laggard", 90, 601)
                laggard[field] = None
                self.run_snapshot(
                    [self.row("node-a", 100, 601), self.row("node-b", 100, 601), laggard]
                )
                for name in ("node-a", "node-b"):
                    self.assertTrue(self.state["nodes"][f"testnet/{name}"]["alerting"])
                self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_down_alert_keeps_its_deadline_during_majority_gap(self):
        for elapsed in (0, 600):
            self.run_snapshot(
                [
                    self.row("node-a", 100, 601 + elapsed),
                    self.row("node-b", 100, 601 + elapsed),
                    self.row("resync", 90, 5, "healthy"),
                    self.row("down", None, None, "rpc_error", block_hash=""),
                ],
                now=self.NOW + elapsed,
            )
            self.assertEqual(len(self.posted), int(elapsed == 600))
        self.assertIn("`down` down for 10m\n", self.posted[0])

    def test_a_former_participant_is_alerted_when_majority_moves_ahead(self):
        self.run_snapshot([self.row(f"node-{i}", 100, 601) for i in range(3)])
        self.assertEqual(self.posted, [])
        self.run_snapshot(
            [
                self.row("node-0", 101, 5, "healthy"),
                self.row("node-1", 101, 5, "healthy"),
                self.row("node-2", 100, 661),
            ],
            now=self.NOW + 60,
        )
        self.assertEqual(len(self.posted), 1)
        self.assertIn("`node-2` stalled", self.posted[0])

    def test_majority_incident_survives_state_reload_without_duplicate(self):
        rows = [
            self.row("node-a", 100, 1801),
            self.row("node-b", 100, 1801),
            self.row("laggard", 90, 601),
        ]
        self.run_snapshot(rows)
        self.assertEqual(len(self.posted), 1)
        self.state = json.loads(json.dumps(self.state))
        self.instance = watchdog.Watchdog([self.fleet], self.args)
        self.run_snapshot(rows, now=self.NOW + 60)
        self.assertEqual(len(self.posted), 1)
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertTrue(self.state["nodes"]["testnet/laggard"]["alerting"])

    def test_higher_reference_breaks_existing_group_and_exposes_stalled_nodes(self):
        self.run_snapshot(
            [self.row(f"node-{i}", 100, 1801) for i in range(3)]
            + [self.row("laggard", 90, 1900, block_hash="bbbb")]
        )
        self.assertEqual(len(self.posted), 1)
        self.posted.clear()
        self.run_snapshot(
            [
                self.row("node-0", 101, 5, "healthy", block_hash="cccc"),
                self.row("node-1", 100, 1861),
                self.row("node-2", 100, 1861),
                self.row("laggard", 90, 1960, block_hash="bbbb"),
            ],
            now=self.NOW + 60,
        )
        self.assertEqual(len(self.posted), 1)
        self.assertIn("network height advanced", self.posted[0])
        for name in ("node-1", "node-2", "laggard"):
            self.assertTrue(self.state["nodes"][f"testnet/{name}"]["alerting"])
        self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_failed_majority_delivery_does_not_hide_laggard_and_retries(self):
        rows = [
            self.row("node-a", 100, 1801),
            self.row("node-b", 100, 1801),
            self.row("laggard", 90, 601),
        ]
        watchdog.post_slack = lambda text, _args: (
            self.posted.append(text), "observed tip" not in text
        )[1]
        self.run_snapshot(rows)
        self.assertEqual(self.state["shared_stalls"], {})
        self.assertEqual(self.state["nodes"], {})
        self.assertIn("`laggard` stalled", self.posted[0])
        self.assertEqual(len(self.posted), 1)
        watchdog.post_slack = lambda text, _args: (self.posted.append(text), True)[1]
        self.run_snapshot(rows, now=self.NOW + 60)
        self.assertEqual(len(self.posted), 2)
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_stall_to_rpc_failure_is_a_change_and_still_alerts_when_due(self):
        self.run_snapshot([self.row("node-a", 100, 601)])
        self.posted.clear()
        down = [self.row("node-a", None, None, "rpc_error", block_hash="")]
        self.run_snapshot(down, now=self.NOW + 60)
        self.assertEqual(len(self.posted), 1)
        self.assertIn("condition changed from stalled", self.posted[0])
        self.assertNotIn(":white_check_mark:", self.posted[0])
        self.run_snapshot(down, now=self.NOW + 660)
        self.assertEqual(len(self.posted), 2)
        self.assertIn("`node-a` down for 10m\n", self.posted[1])
        self.assertTrue(self.state["nodes"]["testnet/node-a"]["alerting"])

    def test_only_healthy_node_transition_uses_green_recovery(self):
        for health in ("healthy", "stale", "down", "rpc_error", "starting", None):
            with self.subTest(health=health):
                text = watchdog.node_recovery_text(
                    self.fleet,
                    self.row("node-a", 101, 5, health),
                    {"condition": "stalled"},
                )
                self.assertEqual(":white_check_mark:" in text, health == "healthy")
                self.assertEqual("recovered from" in text, health == "healthy")

    def test_common_height_recovery_posts_once_after_progress(self):
        stalled = [
            self.row("node-a", 4_302_737, 1_817),
            self.row("node-b", 4_302_737, 1_816),
        ]
        self.run_snapshot(stalled)
        self.posted.clear()

        advanced = [
            self.row("node-a", 4_302_790, 5, "healthy"),
            self.row("node-b", 4_302_790, 5, "healthy"),
        ]
        self.run_snapshot(advanced, now=self.NOW + 60)

        self.assertEqual(len(self.posted), 1)
        self.assertIn("network height advanced", self.posted[0])
        self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_divergence_recovers_fleet_and_alerts_lagging_node(self):
        stalled = [
            self.row("node-a", 4_302_737, 1_817),
            self.row("node-b", 4_302_737, 1_816),
        ]
        self.run_snapshot(stalled)
        self.posted.clear()

        diverged = [
            self.row("node-a", 4_302_800, 5, "healthy"),
            self.row("node-b", 4_302_737, 1_876),
        ]
        self.run_snapshot(diverged, now=self.NOW + 60)

        self.assertEqual(len(self.posted), 1)
        self.assertIn("network height advanced", self.posted[0])
        self.assertIn("`node-b` stalled", self.posted[0])

    def test_matching_height_with_different_hashes_keeps_node_alerts(self):
        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 601, block_hash="aaaa"),
                self.row("node-b", 4_302_737, 601, block_hash="bbbb"),
            ]
        )

        self.assertEqual(len(self.posted), 1)
        self.assertTrue(all("stalled" in post for post in self.posted))
        self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_missing_hash_keeps_node_alerts(self):
        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 601),
                self.row("node-b", 4_302_737, 601, block_hash=""),
            ]
        )

        self.assertEqual(len(self.posted), 1)
        self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_fork_closes_shared_alert_before_posting_node_alerts(self):
        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 1_801, block_hash="aaaa"),
                self.row("node-b", 4_302_737, 1_801, block_hash="aaaa"),
            ]
        )
        self.posted.clear()

        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 1_861, block_hash="aaaa"),
                self.row("node-b", 4_302_737, 1_861, block_hash="bbbb"),
            ],
            now=self.NOW + 60,
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("shared stall tracking changed", self.posted[0])
        self.assertNotIn(":white_check_mark:", self.posted[0])
        self.assertIn("`node-a` stalled", self.posted[0])
        self.assertIn("`node-b` stalled", self.posted[0])
        self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])

    def test_threshold_skew_never_posts_a_constituent_node_alert(self):
        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 601),
                self.row("node-b", 4_302_737, 541),
            ]
        )
        self.assertEqual(self.posted, [])

        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 1_861),
                self.row("node-b", 4_302_737, 1_801),
            ],
            now=self.NOW + 1_260,
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("observed tip has not advanced", self.posted[0])
        self.assertTrue(
            all(not entry["alerting"] for entry in self.state["nodes"].values())
        )

    def test_new_tip_after_polling_gap_gets_a_new_timer(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_200, block_hash="aaaa"),
                self.row("node-b", 100, 1_200, block_hash="aaaa"),
            ]
        )
        self.run_snapshot(
            [
                self.row("node-a", 101, 660, block_hash="bbbb"),
                self.row("node-b", 101, 660, block_hash="bbbb"),
            ],
            now=self.NOW + 660,
        )

        self.assertEqual(self.posted, [])
        entry = self.state["shared_stalls"]["testnet"]
        self.assertEqual(entry["event_height"], 101)
        self.assertEqual(entry["event_hash"], "bbbb")
        self.assertEqual(entry["bad_since"], self.NOW)

    def test_alerted_old_tip_recovers_before_new_tip_timer_starts(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_801, block_hash="aaaa"),
                self.row("node-b", 100, 1_801, block_hash="aaaa"),
            ]
        )
        self.posted.clear()

        self.run_snapshot(
            [
                self.row("node-a", 101, 660, block_hash="bbbb"),
                self.row("node-b", 101, 660, block_hash="bbbb"),
            ],
            now=self.NOW + 660,
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("network height advanced", self.posted[0])
        self.assertFalse(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertEqual(
            self.state["shared_stalls"]["testnet"]["event_height"], 101
        )

    def test_preexisting_node_alert_represents_the_shared_incident(self):
        self.state["nodes"]["testnet/node-a"] = {
            "condition": "stalled",
            "bad_since": self.NOW - 2_000,
            "alerting": True,
            "alert_height": 4_302_737,
        }
        self.run_snapshot(
            [
                self.row("node-a", 4_302_737, 1_900),
                self.row("node-b", 4_302_737, 1_900),
            ]
        )

        self.assertEqual(self.posted, [])
        shared = self.state["shared_stalls"]["testnet"]
        self.assertFalse(shared["alerting"])
        self.assertEqual(shared["owner"], "node:node-a")
        self.assertTrue(self.state["nodes"]["testnet/node-a"]["alerting"])

    def test_timer_reset_does_not_replace_a_latched_node_owner(self):
        self.state["nodes"]["testnet/node-a"] = {
            "condition": "stalled",
            "bad_since": 0,
            "alerting": True,
            "alert_height": 100,
        }
        self.state["shared_stalls"]["testnet"] = {
            "condition": "stalled",
            "event_height": 100,
            "event_hash": "aaaa",
            "node_names": ["node-a", "node-b"],
            "bad_since": 0,
            "alerting": False,
        }

        self.run_snapshot(
            [
                self.row("node-a", 100, 5, "healthy", block_hash="aaaa"),
                self.row("node-b", 100, 5, "healthy", block_hash="aaaa"),
            ]
        )

        self.assertEqual(self.posted, [])
        self.assertTrue(self.state["nodes"]["testnet/node-a"]["alerting"])
        self.assertEqual(
            self.state["shared_stalls"]["testnet"]["owner"],
            "node:node-a",
        )

    def test_missed_progress_closes_old_node_event_before_new_shared_event(self):
        self.run_snapshot([self.row("node-a", 100, 601, block_hash="aaaa")])
        self.assertEqual(len(self.posted), 1)
        self.assertIn("`node-a` stalled", self.posted[0])

        self.run_snapshot(
            [
                self.row("node-a", 101, 660, block_hash="bbbb"),
                self.row("node-b", 101, 660, block_hash="bbbb"),
            ],
            now=self.NOW + 60,
        )

        self.assertEqual(len(self.posted), 2)
        self.assertIn("`node-a` condition changed from stalled", self.posted[1])
        self.assertFalse(self.state["nodes"]["testnet/node-a"]["alerting"])
        self.assertEqual(
            self.state["nodes"]["testnet/node-a"]["event_height"], 101
        )

        self.posted.clear()
        self.run_snapshot(
            [
                self.row("node-a", 101, 1_801, block_hash="bbbb"),
                self.row("node-b", 101, 1_801, block_hash="bbbb"),
            ],
            now=self.NOW + 1_201,
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("observed tip has not advanced", self.posted[0])
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertFalse(self.state["nodes"]["testnet/node-a"]["alerting"])

    def test_resync_to_lower_height_keeps_one_latched_node_event(self):
        self.run_snapshot([self.row("node-a", 100, 601, block_hash="aaaa")])
        self.posted.clear()

        self.run_snapshot(
            [self.row("node-a", 50, 5, "healthy", block_hash="bbbb")],
            now=self.NOW + 60,
        )
        entry = self.state["nodes"]["testnet/node-a"]
        self.assertEqual(self.posted, [])
        self.assertTrue(entry["alerting"])
        self.assertEqual(entry["alert_height"], 50)
        self.assertEqual(entry["event_height"], 50)

        self.run_snapshot(
            [self.row("node-a", 50, 601, block_hash="bbbb")],
            now=self.NOW + 660,
        )
        self.assertEqual(self.posted, [])
        self.assertTrue(self.state["nodes"]["testnet/node-a"]["alerting"])

    def test_retained_shared_owner_suppresses_the_remaining_node(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_801, block_hash="aaaa"),
                self.row("node-b", 100, 1_801, block_hash="aaaa"),
            ]
        )
        self.posted.clear()

        self.run_snapshot(
            [
                self.row("node-a", 100, 1_861, block_hash="aaaa"),
                self.row("node-b", 100, 1_861, "down", block_hash="aaaa"),
            ],
            now=self.NOW + 60,
        )

        self.assertEqual(self.posted, [])
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertFalse(self.state["nodes"]["testnet/node-a"]["alerting"])

    def test_malformed_rows_cannot_silently_clear_a_shared_owner(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_801, block_hash="aaaa"),
                self.row("node-b", 100, 1_801, block_hash="aaaa"),
            ]
        )
        self.posted.clear()

        malformed = [
            self.row("node-a", 100, None, block_hash="aaaa"),
            self.row("node-b", 100, None, block_hash="aaaa"),
        ]
        self.run_snapshot(malformed, now=self.NOW + 60)

        self.assertEqual(self.posted, [])
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertTrue(
            all(not entry["alerting"] for entry in self.state["nodes"].values())
        )

    def test_non_finite_timers_are_not_stall_evidence(self):
        for timer in (float("nan"), float("inf"), "-inf", True):
            with self.subTest(timer=timer):
                self.state = {
                    "version": watchdog.STATE_VERSION,
                    "nodes": {},
                    "fleets": {},
                    "shared_stalls": {},
                }
                self.posted.clear()
                self.run_snapshot([self.row("node-a", 100, timer)])
                self.assertEqual(self.posted, [])
                self.assertEqual(
                    self.state["nodes"]["testnet/node-a"]["condition"], "ok"
                )

    def test_non_finite_persisted_timer_does_not_crash_reconciliation(self):
        self.state["nodes"]["testnet/node-a"] = {
            "condition": "stalled",
            "bad_since": float("inf"),
            "alerting": False,
            "event_height": 100,
        }

        self.run_snapshot([self.row("node-a", 100, 700.0)])

        self.assertEqual(len(self.posted), 1)
        self.assertTrue(self.state["nodes"]["testnet/node-a"]["alerting"])

    def test_failed_shared_recovery_aborts_constituent_alerts(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_801, block_hash="aaaa"),
                self.row("node-b", 100, 1_801, block_hash="aaaa"),
            ]
        )
        self.posted.clear()

        def fail_recovery(text, _args):
            self.posted.append(text)
            return "shared stall tracking changed" not in text

        watchdog.post_slack = fail_recovery
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_861, block_hash="aaaa"),
                self.row("node-b", 100, 1_861, block_hash="bbbb"),
            ],
            now=self.NOW + 60,
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("shared stall tracking changed", self.posted[0])
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertTrue(
            all(not entry["alerting"] for entry in self.state["nodes"].values())
        )

    def test_failed_shared_alert_retries_without_constituent_alerts(self):
        watchdog.post_slack = lambda text, _args: (self.posted.append(text), False)[1]
        rows = [
            self.row("node-a", 100, 1_801, block_hash="aaaa"),
            self.row("node-b", 100, 1_801, block_hash="aaaa"),
        ]

        self.run_snapshot(rows)

        self.assertEqual(len(self.posted), 1)
        self.assertEqual(self.state["shared_stalls"], {})
        self.assertTrue(
            all(not entry["alerting"] for entry in self.state["nodes"].values())
        )

        watchdog.post_slack = lambda text, _args: (self.posted.append(text), True)[1]
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_861, block_hash="aaaa"),
                self.row("node-b", 100, 1_861, block_hash="aaaa"),
            ],
            now=self.NOW + 60,
        )

        self.assertEqual(len(self.posted), 2)
        self.assertTrue(self.state["shared_stalls"]["testnet"]["alerting"])
        self.assertTrue(
            all(not entry["alerting"] for entry in self.state["nodes"].values())
        )

    def test_failed_node_recovery_aborts_new_shared_event(self):
        self.run_snapshot([self.row("node-a", 100, 601, block_hash="aaaa")])
        old_node = dict(self.state["nodes"]["testnet/node-a"])
        self.posted.clear()
        watchdog.post_slack = lambda text, _args: (self.posted.append(text), False)[1]

        self.run_snapshot(
            [
                self.row("node-a", 101, 660, block_hash="bbbb"),
                self.row("node-b", 101, 660, block_hash="bbbb"),
            ],
            now=self.NOW + 60,
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("`node-a` condition changed from stalled", self.posted[0])
        self.assertEqual(self.state["nodes"]["testnet/node-a"], old_node)
        self.assertEqual(self.state["shared_stalls"]["testnet"]["condition"], "ok")

    def test_failed_dashboard_recovery_aborts_stall_processing(self):
        self.state["fleets"]["testnet"] = {
            "condition": "unreachable",
            "bad_since": self.NOW - 1_000,
            "alerting": True,
        }
        watchdog.post_slack = lambda text, _args: (self.posted.append(text), False)[1]

        self.run_snapshot(
            [
                self.row("node-a", 100, 1_900, block_hash="aaaa"),
                self.row("node-b", 100, 1_900, block_hash="aaaa"),
            ]
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("dashboard recovered", self.posted[0])
        self.assertTrue(self.state["fleets"]["testnet"]["alerting"])
        self.assertEqual(self.state["nodes"], {})
        self.assertEqual(self.state["shared_stalls"], {})

    def test_pr802_duplicate_owners_migrate_to_one_node_owner(self):
        self.state["nodes"]["testnet/node-a"] = {
            "condition": "stalled",
            "bad_since": self.NOW - 2_000,
            "alerting": True,
            "alert_height": 100,
        }
        self.state["shared_stalls"]["testnet"] = {
            "condition": "stalled",
            "bad_since": self.NOW - 2_000,
            "alerting": True,
            "alert_height": 100,
        }

        self.run_snapshot(
            [
                self.row("node-a", 100, 1_900, block_hash="aaaa"),
                self.row("node-b", 100, 1_900, block_hash="aaaa"),
            ]
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("constituent node alert continues", self.posted[0])
        shared = self.state["shared_stalls"]["testnet"]
        self.assertFalse(shared["alerting"])
        self.assertEqual(shared["owner"], "node:node-a")
        self.assertTrue(self.state["nodes"]["testnet/node-a"]["alerting"])

    def test_multiple_constituent_owners_reconcile_to_one_node(self):
        for node_name in ("node-a", "node-b"):
            self.state["nodes"][f"testnet/{node_name}"] = {
                "condition": "stalled",
                "bad_since": self.NOW - 2_000,
                "alerting": True,
                "alert_height": 100,
            }

        self.run_snapshot(
            [
                self.row("node-a", 100, 1_900, block_hash="aaaa"),
                self.row("node-b", 100, 1_900, block_hash="aaaa"),
            ]
        )

        self.assertEqual(len(self.posted), 1)
        self.assertIn("`node-b` duplicate stall alert cleared", self.posted[0])
        self.assertTrue(self.state["nodes"]["testnet/node-a"]["alerting"])
        self.assertFalse(self.state["nodes"]["testnet/node-b"]["alerting"])
        self.assertEqual(
            self.state["shared_stalls"]["testnet"]["owner"],
            "node:node-a",
        )

    def test_failed_pr802_migration_recovery_preserves_both_states(self):
        old_node = {
            "condition": "stalled",
            "bad_since": self.NOW - 2_000,
            "alerting": True,
            "alert_height": 100,
        }
        old_shared = {
            "condition": "stalled",
            "bad_since": self.NOW - 2_000,
            "alerting": True,
            "alert_height": 100,
        }
        self.state["nodes"]["testnet/node-a"] = dict(old_node)
        self.state["shared_stalls"]["testnet"] = dict(old_shared)
        watchdog.post_slack = lambda text, _args: (self.posted.append(text), False)[1]

        self.run_snapshot(
            [
                self.row("node-a", 100, 1_900, block_hash="aaaa"),
                self.row("node-b", 100, 1_900, block_hash="aaaa"),
            ]
        )

        self.assertEqual(len(self.posted), 1)
        self.assertEqual(self.state["nodes"]["testnet/node-a"], old_node)
        self.assertEqual(self.state["shared_stalls"]["testnet"], old_shared)

    def test_membership_timer_boundary_persists_after_removal(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_000, block_hash="aaaa"),
                self.row("node-b", 100, 1_000, block_hash="aaaa"),
                self.row("node-c", 100, 2_000, block_hash="aaaa"),
            ]
        )

        for now in (self.NOW + 60, self.NOW + 120):
            self.run_snapshot(
                [
                    self.row("node-a", 100, now, block_hash="aaaa"),
                    self.row("node-b", 100, now, block_hash="aaaa"),
                ],
                now=now,
            )

        shared = self.state["shared_stalls"]["testnet"]
        self.assertEqual(self.posted, [])
        self.assertEqual(shared["bad_since"], self.NOW - 1_000)
        self.assertEqual(shared["timer_floor"], self.NOW - 1_000)

    def test_membership_timer_boundary_persists_after_addition(self):
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_200, block_hash="aaaa"),
                self.row("node-b", 100, 1_200, block_hash="aaaa"),
            ]
        )
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_260, block_hash="aaaa"),
                self.row("node-b", 100, 1_260, block_hash="aaaa"),
                self.row("node-c", 100, 60, block_hash="aaaa"),
            ],
            now=self.NOW + 60,
        )
        self.run_snapshot(
            [
                self.row("node-a", 100, 1_320, block_hash="aaaa"),
                self.row("node-b", 100, 1_320, block_hash="aaaa"),
                self.row("node-c", 100, 120, block_hash="aaaa"),
            ],
            now=self.NOW + 120,
        )

        shared = self.state["shared_stalls"]["testnet"]
        self.assertEqual(self.posted, [])
        self.assertEqual(shared["bad_since"], self.NOW)
        self.assertEqual(shared["timer_floor"], self.NOW)


def make_release_state(**overrides):
    defaults = {
        "name": "mainnet",
        "url": "https://example.invalid/release-state/latest.json",
        "stale_after": 172800.0,
        "required_files": (
            "main-checkpoints.txt",
            "mainnet-frontier.bin",
            "mainnet-treestate-subtrees.bin",
            "mainnet-frontier-grid.bin",
        ),
    }
    defaults.update(overrides)
    return watchdog.ReleaseState(**defaults)


ALL_FILES = {
    "main-checkpoints.txt": {},
    "mainnet-frontier.bin": {},
    "mainnet-treestate-subtrees.bin": {},
    "mainnet-frontier-grid.bin": {},
}


class ReleaseStateConditionTests(unittest.TestCase):
    """The published artifact, not the unit, is what tells us the pipeline is alive."""

    NOW = 1_800_000_000.0

    def pointer(self, age_seconds=0.0, height=3457371):
        stamp = watchdog.datetime.datetime.fromtimestamp(
            self.NOW - age_seconds, watchdog.datetime.timezone.utc
        )
        return {
            "height": height,
            "generated_at": stamp.isoformat().replace("+00:00", "Z"),
        }

    def condition(self, pointer, files, target=None):
        return watchdog.release_state_condition(
            target or make_release_state(), pointer, {"files": files}, self.NOW
        )

    def test_fresh_complete_bundle_is_ok(self):
        cond, _ = self.condition(self.pointer(age_seconds=3600.0), ALL_FILES)
        self.assertEqual(cond, "ok")

    def test_a_bundle_past_its_window_is_stale(self):
        cond, detail = self.condition(self.pointer(age_seconds=200_000.0), ALL_FILES)
        self.assertEqual(cond, "stale")
        self.assertIn("ago", detail)

    def test_one_missed_daily_export_does_not_alert(self):
        # The generator runs daily; a 48h window has to tolerate a single miss.
        cond, _ = self.condition(self.pointer(age_seconds=90_000.0), ALL_FILES)
        self.assertEqual(cond, "ok")

    def test_a_fresh_bundle_missing_the_grid_is_incomplete(self):
        # The regression the retired snapshot-host publisher would have caused: a
        # perfectly fresh three-file bundle that no freshness check would flag.
        three_files = {k: v for k, v in ALL_FILES.items() if "grid" not in k}
        cond, detail = self.condition(self.pointer(age_seconds=60.0), three_files)
        self.assertEqual(cond, "incomplete")
        self.assertIn("mainnet-frontier-grid.bin", detail)

    def test_missing_file_outranks_staleness(self):
        three_files = {k: v for k, v in ALL_FILES.items() if "grid" not in k}
        cond, _ = self.condition(self.pointer(age_seconds=999_999.0), three_files)
        self.assertEqual(cond, "incomplete")

    def test_unparsable_timestamp_is_reported_not_silently_ok(self):
        cond, _ = self.condition({"height": 1, "generated_at": "nonsense"}, ALL_FILES)
        self.assertEqual(cond, "unreadable")

    def test_absent_timestamp_is_reported(self):
        cond, _ = self.condition({"height": 1}, ALL_FILES)
        self.assertEqual(cond, "unreadable")


    def test_absent_file_list_is_reported_not_treated_as_healthy(self):
        # A pointer with no usable meta_url, or a half-failed meta fetch, must not look
        # identical to a healthy bundle.
        cond, detail = watchdog.release_state_condition(
            make_release_state(), self.pointer(age_seconds=60.0), {}, self.NOW
        )
        self.assertEqual(cond, "unreadable")
        self.assertIn("meta.files", detail)

    def test_non_object_file_list_is_reported(self):
        cond, _ = watchdog.release_state_condition(
            make_release_state(), self.pointer(age_seconds=60.0),
            {"files": ["a", "b"]}, self.NOW,
        )
        self.assertEqual(cond, "unreadable")


class ReleaseStateAlertTests(unittest.TestCase):
    """Fetch failures wait, while invalid bundles still alert immediately."""

    def setUp(self):
        """Create an isolated release-state lane with captured notifications."""
        self.target = make_release_state()
        self.lane = watchdog.Watchdog([], make_args())
        self.posted = []
        self.lane.notify = lambda text, args: (self.posted.append(text), True)[1]
        self.state = {"version": watchdog.STATE_VERSION}
        self.now = ReleaseStateConditionTests.NOW
        self.pointer = {
            "height": 3457371,
            "meta_url": "https://example.invalid/release-state/v1/3457371/meta.json",
            "generated_at": watchdog.datetime.datetime.fromtimestamp(
                self.now, watchdog.datetime.timezone.utc
            ).isoformat(),
        }
        self.healthy = [self.pointer, {"files": ALL_FILES}]

    def poll(self, elapsed, responses):
        """Feed pointer/metadata responses through the production alert handler."""
        with patch.object(watchdog, "fetch_json", side_effect=responses):
            self.lane.handle_release_state(
                self.state, self.target, self.now + elapsed, False,
            )

    def http_error(self, code):
        """Create an HTTP failure and close its response when the test finishes."""
        error = watchdog.urllib.error.HTTPError(self.target.url, code, "error", {}, None)
        self.addCleanup(error.close)
        return error

    def fetch_failures(self):
        """Return every kind of failed pointer or metadata read the edge has produced."""
        return [
            TimeoutError("read timed out"),
            watchdog.urllib.error.URLError(TimeoutError("connect timed out")),
            watchdog.urllib.error.URLError("name resolution failed"),
            http.client.RemoteDisconnected(
                "Remote end closed connection without response"
            ),
            *[
                self.http_error(code)
                for code in (403, 404, 429, 500, 502, 503, 504, 599, 600)
            ],
            json.JSONDecodeError("invalid JSON", "", 0),
        ]

    def test_fetch_errors_at_either_url_wait_an_hour(self):
        """The grace applies to every failed read of the pointer or its metadata."""
        cases = [
            (str(error), metadata, [self.pointer, error] if metadata else error)
            for error in self.fetch_failures()
            for metadata in (False, True)
        ]
        cases.append(("pointer has no meta_url", False, [{}, {"files": ALL_FILES}]))
        for name, metadata, responses in cases:
            with self.subTest(error=name, metadata=metadata):
                self.state = {}
                self.posted.clear()
                for elapsed in (0, 60, 3599, 3600, 3660):
                    self.poll(elapsed, responses)
                    self.assertEqual(len(self.posted), int(elapsed >= 3600))
                self.assertIn("unreachable", self.posted[0])
                self.poll(3720, self.healthy)
                self.assertEqual(len(self.posted), 2)
                self.assertIn("recovered from unreachable", self.posted[1])
                self.poll(3780, self.healthy)
                self.assertEqual(len(self.posted), 2)

    def test_brief_failure_has_no_recovery_and_resets_the_timer(self):
        """A healthy poll clears an unannounced failure without sending recovery."""
        self.poll(0, TimeoutError())
        self.poll(64, self.healthy)
        self.assertEqual(self.posted, [])
        self.assertEqual(self.state["release_state"]["mainnet"]["condition"], "ok")
        self.poll(120, self.http_error(429))
        self.poll(3719, TimeoutError())
        self.assertEqual(self.posted, [])
        self.poll(3720, TimeoutError())
        self.assertEqual(len(self.posted), 1)

    def test_mixed_fetch_errors_keep_the_timer_across_restart(self):
        """A saved timeout followed by other failures remains one continuous incident."""
        self.poll(0, TimeoutError())
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            watchdog.save_state(path, self.state)
            self.state = watchdog.load_state(path)
        self.lane = watchdog.Watchdog([], make_args())
        self.lane.notify = lambda text, args: (self.posted.append(text), True)[1]
        for elapsed, error in (
            (60, self.http_error(429)),
            (1800, http.client.RemoteDisconnected("closed")),
            (3599, self.http_error(503)),
            (3600, self.http_error(404)),
        ):
            self.poll(elapsed, error)
            self.assertEqual(len(self.posted), int(elapsed >= 3600))

    def test_invalid_and_stale_bundles_alert_immediately(self):
        """Successful reads never defer malformed, incomplete, or stale bundle alerts."""
        cases = [
            ([self.pointer, {}], "unreadable"),
            ([{**self.pointer, "generated_at": "invalid"}, {"files": ALL_FILES}], "unreadable"),
            ([self.pointer, {"files": {}}], "incomplete"),
            ([{**self.pointer, "generated_at": "2000-01-01T00:00:00Z"}, {"files": ALL_FILES}], "stale"),
        ]
        for responses, condition in cases:
            with self.subTest(condition=condition, responses=responses):
                self.state = {}
                self.posted.clear()
                self.poll(0, TimeoutError())
                self.poll(60, responses)
                self.assertEqual(len(self.posted), 1)
                self.assertIn(f"release state* {condition}", self.posted[0])

    def test_active_bundle_alert_survives_transient_errors_until_recovery(self):
        """Failed reads cannot erase an alert or duplicate it when the bad bundle returns."""
        cases = [
            ([self.pointer, {}], "unreadable"),
            ([self.pointer, {"files": {}}], "incomplete"),
            ([{**self.pointer, "generated_at": "2000-01-01T00:00:00Z"}, {"files": ALL_FILES}], "stale"),
        ]
        for invalid, condition in cases:
            with self.subTest(condition=condition):
                self.state = {"version": watchdog.STATE_VERSION}
                self.posted.clear()
                self.poll(0, invalid)
                self.assertEqual(len(self.posted), 1)
                for elapsed, responses in (
                    (60, TimeoutError()),
                    (120, invalid),
                    (180, [self.pointer, self.http_error(503)]),
                    (240, self.http_error(429)),
                    (360, TimeoutError()),
                ):
                    self.poll(elapsed, responses)
                    self.assertEqual(len(self.posted), 1)
                    entry = self.state["release_state"]["mainnet"]
                    self.assertTrue(entry["alerting"])
                    self.assertEqual(entry["condition"], condition)

                # Persist the incident as the main loop does, then restart the lane.
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "state.json"
                    watchdog.save_state(path, self.state)
                    self.state = watchdog.load_state(path)
                self.lane = watchdog.Watchdog([], make_args())
                self.lane.notify = lambda text, args: (self.posted.append(text), True)[1]
                with patch.object(self.lane, "notify", return_value=False):
                    self.poll(420, self.healthy)
                self.assertTrue(self.state["release_state"]["mainnet"]["alerting"])
                self.poll(480, self.healthy)
                self.assertEqual(len(self.posted), 2)
                self.assertIn(f"recovered from {condition}", self.posted[1])
                self.assertFalse(self.state["release_state"]["mainnet"]["alerting"])
                self.poll(540, self.healthy)
                self.assertEqual(len(self.posted), 2)


class ReleaseStateConfigTests(unittest.TestCase):
    def load(self, body):
        import tempfile

        with tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False) as handle:
            handle.write(body)
            path = Path(handle.name)
        return watchdog.load_release_state(path)

    def test_absent_section_is_not_an_error(self):
        # The fleet watchdog must keep working on a config that predates this check.
        self.assertEqual(self.load('[[fleets]]\nname = "t"\nurl = "u"\n'), [])

    def test_defaults_match_the_importer_window(self):
        targets = self.load('[[release_state]]\nname = "mainnet"\nurl = "u"\n')
        self.assertEqual(targets[0].stale_after, 172800)
        self.assertIn("mainnet-frontier-grid.bin", targets[0].required_files)

    def test_duplicate_names_are_rejected(self):
        with self.assertRaises(SystemExit):
            self.load(
                '[[release_state]]\nname = "m"\nurl = "u"\n'
                '[[release_state]]\nname = "m"\nurl = "u"\n'
            )

    def test_missing_url_is_rejected(self):
        with self.assertRaises(SystemExit):
            self.load('[[release_state]]\nname = "m"\n')




class MacForkAlertTests(unittest.TestCase):
    def rows(self, agreeing=9, depth=10):
        def row(name, value):
            return {"name": name, "health": "healthy", "height": 110,
                    "seconds_since_advanced": 0, "block_hash": "c" * 64,
                    "ancestor_hashes": {str(depth): value * 64}}
        return [row("mac-os-cranelift", "a")] + [row("other-%d" % i, "b" if i < agreeing else "a") for i in range(12)]

    def check(self, rows, state=None, fleet="mainnet", now=1000):
        state = {} if state is None else state
        agent = watchdog.Watchdog([], make_args())
        sent=[]
        agent.notify=lambda text,args:(sent.append(text),True)[1]
        agent.handle_mac_fork(state,watchdog.Fleet(fleet,"http://localhost/data","https://status.mainnet.zakura.valargroup.dev/"),rows,now,False)
        return state,sent

    def test_nine_of_twelve_and_eleven_divergent_blocks_alert_once_and_recover(self):
        state,sent=self.check(self.rows())
        self.assertEqual(len(sent),1)
        state,sent=self.check(self.rows(),state)
        self.assertEqual(sent,[])
        state,sent=self.check(self.rows(agreeing=0),state)
        self.assertEqual(sent, [])
        state,sent=self.check(self.rows(agreeing=0),state,now=1030)
        self.assertEqual(sent, [])
        state,sent=self.check(self.rows(agreeing=0),state,now=1060)
        self.assertEqual(len(sent),1)
        self.assertIn("recovered",sent[0])
        self.assertIn("`mac-os-cranelift`", sent[0])
        self.assertNotIn("{MAC_NODE_NAME}", sent[0])

    def test_less_than_seventy_percent_and_ten_blocks_do_not_alert(self):
        for rows in (self.rows(agreeing=8),self.rows(depth=9)):
            self.assertEqual(self.check(rows)[1],[])

    def test_missing_evidence_keeps_offline_peers_in_denominator_and_does_not_recover(self):
        rows=self.rows(agreeing=8)
        rows[-1]["health"]="down"
        self.assertEqual(self.check(rows)[1],[])
        state,_=self.check(self.rows())
        for row in rows:row.pop("ancestor_hashes",None)
        state,sent=self.check(rows,state)
        self.assertEqual(sent,[])
        self.assertTrue(state["mac_forks"]["mainnet"]["alerting"])

    def test_missing_mac_common_ancestor_cannot_alert_or_recover_a_fork(self):
        rows = self.rows()
        rows[0]["ancestor_hashes"] = {"1": "a" * 64, "32": "a" * 64}
        self.assertEqual(self.check(rows)[1], [])
        state, _ = self.check(self.rows())
        for now in (1000, 1030, 1060):
            state, sent = self.check(rows, state, now=now)
            self.assertEqual(sent, [])
            self.assertTrue(state["mac_forks"]["mainnet"]["alerting"])

    def test_testnet_ignored_and_lag_on_same_chain_does_not_alert(self):
        self.assertEqual(self.check(self.rows(),fleet="testnet")[1],[])
        rows=self.rows(agreeing=0)
        for row in rows[1:]:row["height"]=120
        self.assertEqual(self.check(rows)[1],[])

    def test_fork_delivery_retry_and_restart_preserve_incident(self):
        state={}
        agent=watchdog.Watchdog([watchdog.Fleet("mainnet","http://localhost/data","https://status.mainnet.zakura.valargroup.dev/")],make_args())
        snapshot={"rows":self.rows(),"last_poll":1000}
        with patch.object(watchdog,"fetch_json",return_value=snapshot), \
                patch.object(watchdog.time,"time",return_value=1000), \
                patch.object(watchdog,"post_slack",return_value=False):
            agent.run_once(state)
        self.assertEqual(len(state["pending_delivery"]["mainnet"]["messages"]),1)
        state=json.loads(json.dumps(state))
        with patch.object(watchdog,"fetch_json",return_value=snapshot), \
                patch.object(watchdog.time,"time",return_value=1060), \
                patch.object(watchdog,"post_slack",return_value=True) as send:
            agent.run_once(state)
        self.assertEqual(send.call_count,1)
        self.assertTrue(state["mac_forks"]["mainnet"]["alerting"])
        self.assertNotIn("mainnet",state["pending_delivery"])

    def test_recovery_hysteresis_resets_on_flap_or_sample_gap(self):
        entry = {}
        self.assertFalse(watchdog.mac_recovery_ready(entry, 0, True))
        self.assertFalse(watchdog.mac_recovery_ready(entry, 30, True))
        self.assertFalse(watchdog.mac_recovery_ready(entry, 40, False))
        self.assertFalse(watchdog.mac_recovery_ready(entry, 60, True))
        self.assertFalse(watchdog.mac_recovery_ready(entry, 200, True))
        self.assertFalse(watchdog.mac_recovery_ready(entry, 230, True))
        self.assertFalse(watchdog.mac_recovery_ready(entry, 230, True))
        self.assertTrue(watchdog.mac_recovery_ready(entry, 260, True))

    def test_missing_fork_evidence_resets_recovery_streak(self):
        state, _ = self.check(self.rows())
        state, _ = self.check(self.rows(agreeing=0), state, now=1030)
        missing = self.rows(agreeing=0)
        missing[0].pop("ancestor_hashes")
        state, _ = self.check(missing, state, now=1060)
        state, sent = self.check(self.rows(agreeing=0), state, now=1090)
        self.assertEqual(sent, [])
        state, sent = self.check(self.rows(agreeing=0), state, now=1120)
        self.assertEqual(sent, [])
        state, sent = self.check(self.rows(agreeing=0), state, now=1150)
        self.assertEqual(len(sent), 1)

    def test_mute_suppresses_mac_forks_without_altering_state(self):
        with patch.dict(watchdog.os.environ, {"ZAKURA_MAC_CRANELIFT_ALERTS_MUTED": "1"}):
            state, sent = self.check(self.rows())
        self.assertEqual(sent, [])
        self.assertEqual(state, {})

    def test_mute_suppresses_only_mac_node_alerts(self):
        agent = watchdog.Watchdog([], make_args())
        sent = []
        agent.notify = lambda text, args: (sent.append(text), True)[1]
        fleet = watchdog.Fleet("mainnet", "http://localhost/data", "https://status.mainnet.zakura.valargroup.dev/")
        state = {}
        with patch.dict(watchdog.os.environ, {"ZAKURA_MAC_CRANELIFT_ALERTS_MUTED": "1"}):
            for name in ("mac-os-cranelift", "other"):
                row = {"name": name, "health": "down", "height": 110}
                observation = watchdog.NodeObservation(name, row, "down", 0, 180, 110, "a" * 64)
                agent.handle_node_observation(state, fleet, observation, 1000, False)
        self.assertEqual(len(sent), 1)
        self.assertIn("other", sent[0])
        self.assertNotIn("mainnet/zakura-mac-os", state.get("nodes", {}))

    def test_muted_dashboard_row_is_removed_before_fleet_classification(self):
        agent = watchdog.Watchdog([], make_args())
        fleet = watchdog.Fleet("mainnet", "http://localhost/data", "https://example.com/")
        rows = self.rows()
        with patch.dict(watchdog.os.environ, {"ZAKURA_MAC_CRANELIFT_ALERTS_MUTED": "1"}), \
                patch.object(watchdog, "fetch_json", return_value={"rows": rows}), \
                patch.object(agent, "handle_mac_fork") as fork, \
                patch.object(watchdog, "classify_node_observations", return_value=()) as classify:
            agent.observe_fleet({}, fleet, 1000, False)
        self.assertEqual([row["name"] for row in fork.call_args.args[2]],
                         [row["name"] for row in rows[1:]])
        self.assertEqual(classify.call_args.args[0], rows[1:])

    def test_existing_mac_incident_survives_restart_and_requires_sustained_recovery(self):
        agent = watchdog.Watchdog([], make_args())
        sent = []
        agent.notify = lambda text, args: (sent.append(text), True)[1]
        fleet = watchdog.Fleet("mainnet", "http://localhost/data", "https://example.com/")
        key = "mainnet/mac-os-cranelift"
        state = {"nodes": {"mainnet/mac-os-cranelift": {"condition": "down", "alerting": True, "bad_since": 0}}}
        row = self.rows()[0]
        observation = watchdog.NodeObservation(row["name"], row, "ok", 1000, 0, 110, "c" * 64)
        with patch.dict(watchdog.os.environ, {"ZAKURA_MAC_CRANELIFT_ALERTS_MUTED": "0"}):
            agent.reconcile_obsolete_node_alerts(state, fleet, (observation,))
            for now in (1000, 1030):
                agent.handle_node_observation(state, fleet, observation, now, False)
                self.assertTrue(state["nodes"][key]["alerting"])
                self.assertEqual(sent, [])
            agent.handle_node_observation(state, fleet, observation, 1060, False)
        self.assertFalse(state["nodes"][key]["alerting"])
        self.assertEqual(len(sent), 1)
        self.assertIn("mac-os-cranelift", sent[0])
        self.assertNotIn("mainnet/zakura-mac-os", state["nodes"])

    def test_existing_canonical_mac_incident_is_reused(self):
        canonical = "mainnet/mac-os-cranelift"
        self.assertEqual(watchdog.node_state_key("mainnet", "mac-os-cranelift"), canonical)

    def test_dashboard_failure_resets_existing_mac_recovery(self):
        agent = watchdog.Watchdog([], make_args())
        agent.notify = lambda *_: True
        key = "mainnet/mac-os-cranelift"
        state = {"nodes": {"mainnet/mac-os-cranelift": {"alerting": True, "mac_recovery": {"since": 0}}}}
        fleet = watchdog.Fleet("mainnet", "http://localhost/data", "https://example.com/")
        agent.handle_fleet_error(state, fleet, ValueError("unavailable"), 1000, False)
        self.assertNotIn("mac_recovery", state["nodes"][key])
        self.assertTrue(state["nodes"][key]["alerting"])
        self.assertEqual(watchdog.node_state_key("testnet", "mac-os-cranelift"),
                         "testnet/mac-os-cranelift")

    def test_fork_quorum_uses_common_height_for_nodes_with_different_tips(self):
        rows = self.rows()
        for row in rows[1:]:
            row['height'] = 120
            row['ancestor_hashes'] = {'20': row['ancestor_hashes']['10']}
        self.assertEqual(len(self.check(rows)[1]), 1)

    def test_delivered_stall_height_survives_restart(self):
        canonical = "mainnet/mac-os-cranelift"
        state = json.loads(json.dumps({'nodes': {canonical: {'condition': 'stalled',
            'alerting': True, 'bad_since': 0, 'alert_height': 110}}}))
        self.assertFalse(watchdog.stall_cleared(state['nodes'][canonical], 110))
        self.assertTrue(watchdog.stall_cleared(state['nodes'][canonical], 111))

    def test_mac_offline_uses_three_minutes_without_changing_other_nodes(self):
        self.assertEqual(watchdog.node_condition({"name":"mac-os-cranelift","health":"down"},1000,0,make_args())[2],180)
        self.assertEqual(watchdog.node_condition({"name":"other","health":"down"},1000,0,make_args())[2],600)


class MacComparisonLaneTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.args = make_args(mac_comparison=self.root / "comparison.py",
                              mac_comparison_state=self.root,
                              mac_comparison_receipt=self.root / "receipt.json",
                              mac_comparison_alerts=True,
                              mac_comparison_identity=self.root / "identity.json",
                              mac_comparison_public_status=self.root / "public.json")
        (self.root / "identity.json").write_text(json.dumps({"verifier_id": "verifier-" + "a" * 32}))
        self.lane = watchdog.Watchdog([], self.args)
        self.messages = []
        self.lane.notify = lambda text, _: (self.messages.append(text), True)[1]
        self.state = {}

    def observe(self, condition, now, suppressed=False):
        with patch.object(watchdog, "run_comparison", return_value={"condition": condition, "sample_time": now}), \
                patch.object(watchdog.time, "time", return_value=now):
            self.lane.handle_mac_comparison(self.state, now, suppressed)

    def test_sustained_unavailability_reports_only_known_failure_details(self):
        for now, stage in ((1000, "private endpoint"), (1179, "mac_probe"),
                           (1180, "mac_probe"), (1240, "linux_tip")):
            sample = {"condition": "unavailable", "sample_time": now, "failure_stage": stage}
            with patch.object(watchdog, "run_comparison", return_value=sample), \
                    patch.object(watchdog.time, "time", return_value=now):
                self.lane.handle_mac_comparison(self.state, now, False)
            if now < 1180:
                self.assertEqual(self.messages, [])
        self.assertEqual(self.messages, [
            "Zakura compiler comparison: unavailable (could not get a status sample from the Mac probe)"
        ])
        self.observe("matching", 1300)
        self.assertEqual(len(self.messages), 2)
        self.assertIn("recovered", self.messages[-1])

    def test_unknown_failure_detail_is_omitted_from_alert(self):
        for now in (1000, 1180):
            sample = {"condition": "unavailable", "sample_time": now, "failure_stage": "private endpoint"}
            with patch.object(watchdog, "run_comparison", return_value=sample), \
                    patch.object(watchdog.time, "time", return_value=now):
                self.lane.handle_mac_comparison(self.state, now, False)
        self.assertEqual(self.messages, ["Zakura compiler comparison: unavailable"])

    def test_existing_alert_lifecycle_deduplicates_and_recovers(self):
        self.observe("tree_mismatch", 1000)
        self.observe("tree_mismatch", 1060)
        self.assertEqual(self.messages, ["Zakura compiler comparison: tree_mismatch"])
        self.observe("matching", 1120)
        self.assertEqual(len(self.messages), 2)
        self.assertIn("recovered", self.messages[-1])

    def test_outcome_does_not_depend_on_private_or_public_status_files(self):
        self.assertFalse((self.root / 'status.json').exists())
        self.assertFalse((self.root / 'public.json').exists())
        self.observe("tree_mismatch", 1000)
        self.assertEqual(self.messages, ["Zakura compiler comparison: tree_mismatch"])
        self.assertFalse((self.root / 'status.json').exists())
        self.assertFalse((self.root / 'public.json').exists())

    def test_alternating_failure_reasons_share_one_grace_period(self):
        for now, reason in ((1000, "unavailable"), (1060, "catching_up"),
                            (1120, "chain_disagreement"), (1180, "coverage_gap")):
            self.observe(reason, now)
        self.assertEqual(self.messages, ["Zakura compiler comparison: coverage_gap"])
        self.assertEqual(self.state["mac_comparison"]["mainnet"]["bad_since"], 1000)
        self.observe("unavailable", 1240)
        self.observe("matching", 1300)
        self.assertEqual(len(self.messages), 2)
        self.assertIn("recovered", self.messages[-1])

    def test_mismatch_remains_delivered_across_unavailability(self):
        self.observe("tree_mismatch", 1000)
        self.observe("unavailable", 1060)
        self.observe("matching", 1120)
        self.assertEqual(len(self.messages), 2)
        self.assertIn("recovered", self.messages[-1])

    def test_mismatch_escalation_notifies_once(self):
        self.observe("unavailable", 1000)
        self.observe("unavailable", 1180)
        self.observe("tree_mismatch", 1240)
        self.observe("unavailable", 1300)
        self.observe("tree_mismatch", 1360)
        self.observe("matching", 1420)
        self.assertEqual(len(self.messages), 3)
        self.assertIn("tree_mismatch", self.messages[1])
        self.assertIn("recovered", self.messages[2])

    def test_failed_escalation_preserves_owed_recovery(self):
        self.observe("unavailable", 1000)
        self.observe("unavailable", 1180)
        self.lane.notify = lambda *_: False
        self.observe("tree_mismatch", 1240)
        self.assertTrue(self.state["mac_comparison"]["mainnet"]["alerting"])
        self.assertFalse(self.state["mac_comparison"]["mainnet"]["mismatch_notified"])
        self.lane.notify = lambda text, _: (self.messages.append(text), True)[1]
        self.observe("matching", 1300)
        self.assertEqual(len(self.messages), 2)
        self.assertIn("recovered", self.messages[-1])

    def test_unavailable_outcome_does_not_claim_recovery(self):
        self.observe("tree_mismatch", 1000)
        self.observe("unavailable", 1060)
        self.assertEqual(len(self.messages), 1)
        self.assertTrue(self.state["mac_comparison"]["mainnet"]["alerting"])
        self.observe("matching", 1120)
        self.assertEqual(len(self.messages), 2)

    def test_muting_blocks_both_new_alerts_and_recoveries(self):
        self.observe("tree_mismatch", 1000)
        self.args.mac_comparison_alerts = False
        self.observe("matching", 1060)
        self.observe("chain_disagreement", 1120)
        self.observe("chain_disagreement", 1400)
        self.assertEqual(len(self.messages), 1)
        with patch.object(watchdog, 'run_comparison', return_value={'sample_time': 1400, 'condition': 'matching'}) as run:
            self.lane.handle_mac_comparison(self.state, 1400, False)
        self.assertNotIn('--alerts-enabled', run.call_args.args[0])

    def test_timeout_does_not_use_stale_health_or_skip_other_lanes(self):
        self.observe("matching", 1000)
        self.lane.release_state = [object()]
        with patch.object(self.lane, "handle_release_state") as other, \
             patch.object(watchdog, "run_comparison", side_effect=watchdog.subprocess.TimeoutExpired("private endpoint", 15)):
            self.lane.run_once(self.state)
        other.assert_called_once()
        sample = self.state['mac_comparison']['mainnet']
        self.assertEqual(sample["condition"], "unavailable")
        self.assertNotIn("private endpoint", json.dumps(sample))

    def test_timeout_kills_entire_ssh_process_group(self):
        with patch.object(watchdog.subprocess, "Popen") as launch, patch.object(watchdog.os, "killpg") as kill:
            process = launch.return_value.__enter__.return_value
            process.pid = 12345
            process.stdout.read.return_value = b""
            process.wait.side_effect = [watchdog.subprocess.TimeoutExpired("comparison", 15), 0]
            with self.assertRaises(watchdog.subprocess.TimeoutExpired):
                watchdog.run_comparison(["comparison"])
            self.assertTrue(launch.call_args.kwargs["start_new_session"])
            kill.assert_called_once_with(12345, watchdog.signal.SIGKILL)

    def test_stale_or_malformed_success_is_unavailable(self):
        for outcome in ({'sample_time': 1, 'condition': 'matching'},
                        {'sample_time': True, 'condition': 'matching'},
                        {'sample_time': float('nan'), 'condition': 'matching'},
                        {'sample_time': 1000, 'condition': 'private diagnostic'}, [], None):
            with self.subTest(outcome=outcome), patch.object(watchdog, 'run_comparison', return_value=outcome), \
                    patch.object(watchdog.time, 'time', return_value=1000):
                self.lane.handle_mac_comparison(self.state, 1000, False)
            self.assertEqual(self.state['mac_comparison']['mainnet']['condition'], 'unavailable')

    def test_actual_child_mismatch_survives_abnormal_exit(self):
        import sys
        # Use a real child while omitting the deployment-only account on developer machines.
        original = watchdog.subprocess.Popen
        def launch(*args, **kwargs):
            kwargs.pop('user')
            return original(*args, **kwargs)
        program = "import json; print(json.dumps({'condition':'tree_mismatch','sample_time':1000}), flush=True); raise OSError('fixture')"
        with patch.object(watchdog.subprocess, 'Popen', side_effect=launch):
            outcome = watchdog.run_comparison([sys.executable, '-c', program])
        self.assertEqual(outcome, {'condition': 'tree_mismatch', 'sample_time': 1000})
        with patch.object(watchdog, 'run_comparison', return_value=outcome), \
                patch.object(watchdog.time, 'time', return_value=1000):
            self.lane.handle_mac_comparison(self.state, 1000, False)
        self.assertEqual(self.messages, ['Zakura compiler comparison: tree_mismatch'])

    def test_real_comparator_child_alerts_when_mismatch_storage_fails(self):
        import sys
        package = Path(__file__).resolve().parents[1] / 'zakura-mac-cranelift'
        self.args.mac_comparison.write_text(
            "import sys, time\n"
            + "sys.path[:0] = " + repr([str(package), str(package / 'tests')]) + "\n"
            + "import comparison\nfrom pathlib import Path\nfrom common import atomic_json\n"
            + "from test_comparison_status import Chain, Mac, record, receipt\n"
            + "from unittest.mock import patch\n"
            + "linux, mac = Chain(), Mac()\nmac.now = time.time()\nmac.close = lambda: None\n"
            + "mac.records[11] = record(11)\nmac.records[11]['pools']['ironwood']['root'] = 'cc' * 32\n"
            + "def fail(path, value, **kwargs):\n"
            + " if Path(path).name != 'cursor.json': raise OSError('fixture full disk')\n"
            + " atomic_json(path, value, **kwargs)\n"
            + "with patch('comparison.Remote', return_value=mac), patch('comparison.RPC', return_value=linux), patch('comparison.atomic_json', side_effect=fail):\n"
            + " comparison.main()\n")
        # Keep the test's private receipt and state entirely in its temporary directory.
        sys.path.insert(0, str(package / 'tests'))
        self.addCleanup(lambda: sys.path.remove(str(package / 'tests')))
        sys.path.insert(0, str(package))
        self.addCleanup(lambda: sys.path.remove(str(package)))
        from test_comparison_status import receipt
        self.args.mac_comparison_receipt.write_text(json.dumps(receipt()))
        original = watchdog.subprocess.Popen
        def launch(*args, **kwargs):
            kwargs.pop('user')
            return original(*args, **kwargs)
        with patch.object(watchdog.subprocess, 'Popen', side_effect=launch):
            self.lane.handle_mac_comparison(self.state, watchdog.time.time(), False)
        self.assertEqual(self.messages, ['Zakura compiler comparison: tree_mismatch'])
        self.assertFalse((self.root / 'status.json').exists())
        self.assertFalse((self.root / 'public.json').exists())
        self.assertFalse((self.root / 'incidents').exists())
        self.assertEqual(json.loads((self.root / 'cursor.json').read_text())['cursor'], 10)

    def test_child_timeout_preserves_confirmed_mismatch_only(self):
        for condition in ('tree_mismatch', 'matching'):
            with self.subTest(condition=condition), patch.object(watchdog.subprocess, 'Popen') as launch, \
                    patch.object(watchdog.os, 'killpg'):
                process = launch.return_value.__enter__.return_value
                process.wait.side_effect = [watchdog.subprocess.TimeoutExpired('comparison', 15), -9]
                process.stdout.read.return_value = json.dumps({'condition': condition, 'sample_time': 1000}).encode()
                if condition == 'tree_mismatch':
                    self.assertEqual(watchdog.run_comparison(['comparison'])['condition'], condition)
                else:
                    with self.assertRaises(watchdog.subprocess.TimeoutExpired):
                        watchdog.run_comparison(['comparison'])

    def test_malformed_or_oversized_child_response_is_unavailable(self):
        for response in (b'x' * 4097, b'[]', b'bad', b'null'):
            with self.subTest(response=response[:8]), patch.object(watchdog.subprocess, 'Popen') as launch:
                process = launch.return_value.__enter__.return_value
                process.wait.return_value = 0
                process.stdout.read.return_value = response
                with self.assertRaises(ValueError):
                    watchdog.run_comparison(['comparison'])

class PagerDutyEscalationTests(unittest.TestCase):
    """Only mainnet divergence and fleet-wide stalls page, level-triggered."""

    class Response:
        def __init__(self, status=202):
            self.status = status

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        @staticmethod
        def read(_limit=None):
            return b'{"status":"success"}'

    def setUp(self):
        self.args = make_args(dry_run=False)
        self.agent = watchdog.Watchdog([], self.args)
        self.state = {"pagerduty": {}}
        env = patch.dict(watchdog.os.environ, {"PAGERDUTY_ROUTING_KEY": "test-routing-key"})
        env.start()
        self.addCleanup(env.stop)

    def reconcile(self, status=202, error=None):
        side_effect = error if error is not None else (lambda *_a, **_k: self.Response(status))
        with patch.object(watchdog.urllib.request, "urlopen", side_effect=side_effect) as urlopen:
            self.agent.reconcile_pagerduty(self.state, 1_000.0)
        return [json.loads(call.args[0].data.decode("utf-8")) for call in urlopen.call_args_list]

    def set_entry(self, bucket, condition, alerting, key="mainnet", **extra):
        self.state.setdefault(bucket, {})[key] = {
            "condition": condition, "alerting": alerting, "bad_since": 900.0, **extra,
        }

    def test_divergence_triggers_once_with_stable_dedup_key(self):
        self.set_entry("mac_comparison", "tree_mismatch", True)
        events = self.reconcile()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["event_action"], "trigger")
        self.assertEqual(events[0]["dedup_key"], "zakura/mainnet/mac-comparison")
        self.assertEqual(events[0]["routing_key"], "test-routing-key")
        self.assertEqual(events[0]["payload"]["severity"], "critical")
        self.assertIn("tree_mismatch", events[0]["payload"]["summary"])
        self.assertEqual(self.reconcile(), [])

    def test_lost_visibility_never_pages_and_holds_an_open_page(self):
        for condition in ("coverage_gap", "unavailable", "catching_up"):
            self.set_entry("mac_comparison", condition, True)
            self.assertEqual(self.reconcile(), [])
        self.set_entry("mac_comparison", "chain_disagreement", True)
        self.assertEqual(len(self.reconcile()), 1)
        self.set_entry("mac_comparison", "unavailable", False)
        self.assertEqual(self.reconcile(), [])
        self.set_entry("mac_comparison", "ok", False)
        self.assertEqual(self.reconcile(), [{
            "event_action": "resolve",
            "dedup_key": "zakura/mainnet/mac-comparison",
            "routing_key": "test-routing-key",
        }])
        self.assertEqual(self.state["pagerduty"], {})

    def test_mac_fork_pages_and_resolves_after_existing_recovery(self):
        rows = MacForkAlertTests().rows
        fleet = watchdog.Fleet("mainnet", "http://localhost/data", "https://status.invalid/")
        self.agent.notify = lambda text, args: True
        self.agent.handle_mac_fork(self.state, fleet, rows(), 1_000, False)
        self.assertEqual(
            [event["dedup_key"] for event in self.reconcile()], ["zakura/mainnet/mac-fork"]
        )
        for now in (1_000, 1_030):
            self.agent.handle_mac_fork(self.state, fleet, rows(agreeing=0), now, False)
            self.assertEqual(self.reconcile(), [])
        self.agent.handle_mac_fork(self.state, fleet, rows(agreeing=0), 1_060, False)
        self.assertEqual([event["event_action"] for event in self.reconcile()], ["resolve"])

    def test_only_mainnet_shared_stall_pages(self):
        self.set_entry("shared_stalls", "stalled", True, key="testnet")
        self.state["nodes"] = {"mainnet/node-a": {"condition": "down", "alerting": True}}
        self.state["fleets"] = {"mainnet": {"condition": "unreachable", "alerting": True}}
        self.assertEqual(self.reconcile(), [])
        self.set_entry("shared_stalls", "stalled", True, event_height=4_302_737,
                       node_names=["node-a", "node-b"])
        events = self.reconcile()
        self.assertEqual(events[0]["dedup_key"], "zakura/mainnet/shared-stall")
        self.assertIn("height 4302737 (2 nodes)", events[0]["payload"]["summary"])
        self.assertEqual(events[0]["payload"]["custom_details"]["height"], 4_302_737)
        # A new tip leaves the entry stalled but not alerting, as Slack recovery does.
        self.set_entry("shared_stalls", "stalled", False)
        self.assertEqual([event["event_action"] for event in self.reconcile()], ["resolve"])

    def test_undelivered_slack_batch_still_pages(self):
        self.set_entry("shared_stalls", "ok", False)
        self.state["pending_delivery"] = {"mainnet": {"messages": ["stall"], "state": {
            "shared_stalls": {"mainnet": {"condition": "stalled", "alerting": True}},
        }}}
        self.assertEqual([event["event_action"] for event in self.reconcile()], ["trigger"])

    def test_failed_post_records_nothing_and_retries(self):
        self.set_entry("mac_comparison", "tree_mismatch", True)
        self.assertEqual(len(self.reconcile(status=400)), 1)
        self.assertEqual(self.state["pagerduty"], {})
        self.assertEqual(len(self.reconcile(error=watchdog.urllib.error.URLError("down"))), 1)
        self.assertEqual(self.state["pagerduty"], {})
        self.assertEqual(len(self.reconcile()), 1)
        self.assertIn("zakura/mainnet/mac-comparison", self.state["pagerduty"])

    def test_missing_routing_key_sends_nothing(self):
        self.set_entry("mac_comparison", "tree_mismatch", True)
        with patch.dict(watchdog.os.environ, {"PAGERDUTY_ROUTING_KEY": ""}):
            self.assertEqual(self.reconcile(), [])
        self.assertEqual(self.state["pagerduty"], {})

    def test_muted_and_suppressed_lanes_never_latch_so_never_page(self):
        lane = MacComparisonLaneTests()
        lane.setUp()
        self.addCleanup(lane.temp.cleanup)
        lane.state = self.state
        lane.args.mac_comparison_alerts = False
        lane.observe("tree_mismatch", 1_000)
        self.assertEqual(self.reconcile(), [])
        lane.args.mac_comparison_alerts = True
        lane.observe("tree_mismatch", 1_400, suppressed=True)
        self.assertEqual(self.reconcile(), [])
        self.assertEqual(lane.messages, [])

    def test_mac_comparison_pages_and_recovers_while_slack_is_down(self):
        lane = MacComparisonLaneTests()
        lane.setUp()
        self.addCleanup(lane.temp.cleanup)
        lane.state = self.state
        lane.lane.notify = lambda *_: False
        lane.observe("tree_mismatch", 1000)
        self.assertFalse(self.state["mac_comparison"]["mainnet"]["alerting"])
        self.assertEqual([e["event_action"] for e in self.reconcile()], ["trigger"])
        lane.observe("unavailable", 1060)
        self.assertEqual(self.reconcile(), [])
        lane.observe("matching", 1120)
        self.assertEqual([e["event_action"] for e in self.reconcile()], ["resolve"])

    def test_chain_disagreement_obeys_threshold_without_slack(self):
        lane = MacComparisonLaneTests()
        lane.setUp()
        self.addCleanup(lane.temp.cleanup)
        lane.state = self.state
        lane.lane.notify = lambda *_: False
        lane.observe("chain_disagreement", 1000)
        self.assertEqual(self.reconcile(), [])
        lane.observe("chain_disagreement", 1180)
        self.assertEqual([e["event_action"] for e in self.reconcile()], ["trigger"])

    def test_suppression_and_mute_preserve_existing_page(self):
        self.set_entry("mac_comparison", "tree_mismatch", True)
        self.reconcile()
        self.set_entry("mac_comparison", "ok", False)
        with patch.object(watchdog, "post_pagerduty") as post:
            self.agent.reconcile_pagerduty(self.state, 1000, suppressed=True)
            self.args.mac_comparison_alerts = False
            self.agent.reconcile_pagerduty(self.state, 1000)
        post.assert_not_called()
        self.assertIn("zakura/mainnet/mac-comparison", self.state["pagerduty"])

    def test_failed_resolve_retries_and_keeps_page_open(self):
        self.set_entry("mac_comparison", "tree_mismatch", True)
        self.reconcile()
        self.set_entry("mac_comparison", "ok", False)
        self.reconcile(status=400)
        self.assertIn("zakura/mainnet/mac-comparison", self.state["pagerduty"])
        self.assertEqual([e["event_action"] for e in self.reconcile()], ["resolve"])

    def test_transport_errors_never_log_remote_secrets(self):
        self.set_entry("mac_comparison", "tree_mismatch", True)
        with patch("sys.stderr") as stderr:
            self.reconcile(error=watchdog.urllib.error.URLError("test-routing-key"))
        self.assertNotIn("test-routing-key", str(stderr.write.call_args_list))

    def test_dry_run_prints_without_routing_key_and_sends_nothing(self):
        self.args.dry_run = True
        self.set_entry("mac_comparison", "tree_mismatch", True)
        with patch("sys.stdout") as stdout:
            self.assertEqual(self.reconcile(), [])
        printed = "".join(call.args[0] for call in stdout.write.call_args_list)
        self.assertIn("dry-run PagerDuty event", printed)
        self.assertNotIn("test-routing-key", printed)


if __name__ == "__main__":
    unittest.main()
