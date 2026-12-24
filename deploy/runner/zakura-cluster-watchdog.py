#!/usr/bin/env python3
"""Slack watchdog for Zakura fleet status dashboards.

Polls one or more `zakura-cluster-status.py` `/data` endpoints, tracks sustained
node failures in a small JSON state file, and posts transition alerts to Slack.
Critical mainnet incidents also open and resolve PagerDuty pages.

Only the Python stdlib is used.
"""

from __future__ import annotations

import argparse
import copy
import json
import math
import os
import sys
import subprocess
import signal
import time
import tomllib
import urllib.error
import urllib.request
import datetime

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

# Installed releases are reached through symlinks; import the package that
# shipped with this script.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from zakura_monitoring import compat, difficulty, monitor, nu7, slack  # noqa: E402,F401 - tests patch slack limits
from zakura_monitoring.delivery import deliver_pending, queue_transitions  # noqa: E402
from zakura_monitoring.slack import (  # noqa: E402
    bounded_text,
    post_slack,
    slack_dashboard_url,
    slack_identity,
    slack_plain_text,
)
from zakura_monitoring.state import load_state, save_state  # noqa: E402
# Re-exported so tests and operators keep using this script as the facade.
from zakura_monitoring.slack import (  # noqa: E402,F401
    MAX_SLACK_MESSAGE_CHARS,
    SLACK_TRUNCATION_MARKER,
    post_slack_webhook,
)
from zakura_monitoring.state import STATE_VERSION  # noqa: E402,F401
from zakura_monitoring.suppression import suppression_until  # noqa: E402


DOWN_HEALTH = {"down", "rpc_error"}
MAC_NODE_NAME = "mac-os-cranelift"
COMPARISON_FAILURE_DETAILS = {
    "linux_tip": "could not read the Linux reference tip",
    "mac_probe": "could not get a status sample from the Mac probe",
    "mac_status": "the Mac status sample failed validation",
    "block_comparison": "could not finish comparing blocks and commitment trees",
    "save_cursor": "could not save comparison progress",
    "save_private_status": "could not write private comparison status",
    "publish_status": "could not publish comparison status",
}
PROPAGATION_GRACE_SECONDS = 120
RELEASE_STATE_FETCH_GRACE_SECONDS = 3600
MAX_DECISION_HISTORY = 16
MAX_DECISION_ROWS = 64
MAX_SHARED_DIAGNOSTIC_ROWS = 8
MAX_NODE_DETAIL_CHARS = 512
MAX_ALERT_NAME_CHARS = 128
MAX_ALERT_STATUS_CHARS = 64
MAX_BLOCK_HASH_CHARS = 64
MAX_ALERT_ERROR_CHARS = 2_048
PAGERDUTY_EVENTS_URL = "https://events.pagerduty.com/v2/enqueue"
MAX_PAGERDUTY_SUMMARY_CHARS = 1_024
MAINNET_DASHBOARD_URL = "https://status.mainnet.zakura.valargroup.dev/"
STALL_PIPELINE_METRICS = (
    ("network tip", "sync_estimated_network_tip_height"),
    ("distance", "sync_estimated_distance_to_tip"),
    ("checkpoint next", "checkpoint_processing_next_height"),
    ("checkpoint verified", "checkpoint_verified_height"),
    ("state finalized", "state_finalized_block_height"),
    ("header best", "sync_header_chain_frontier_header_best_height"),
    ("header verified", "sync_header_chain_frontier_verified_best_height"),
    ("header finalized", "sync_header_chain_frontier_finalized_height"),
    ("header progress age", "sync_header_work_last_progress_age_seconds"),
    ("oldest missing", "sync_header_work_oldest_missing_height"),
    ("header in flight", "sync_header_work_in_flight_count"),
    ("block applying", "sync_block_applying"),
    ("apply operations", "sync_zakura_apply_operations"),
    ("apply in flight", "sync_zakura_apply_in_flight"),
    ("oldest apply seconds", "sync_zakura_apply_oldest_seconds"),
    ("block header tip", "sync_block_best_header_tip_height"),
    ("block verified tip", "sync_block_verified_tip_height"),
    ("block fill stop", "sync_block_fill_stop"),
    ("block outstanding", "sync_block_outstanding"),
    ("missing bodies", "sync_block_missing_bodies"),
)
STALL_REPAIR_METRICS = (
    ("stalled height", "state_vct_root_stalled_height"),
    ("state requests", "state_vct_root_repair_requested"),
    ("state retries", "state_vct_root_retry_count"),
    ("sweep frontier", "state_vct_aux_sweep_frontier_height"),
    ("requested", "sync_header_vct_repair_requested_total"),
    ("scheduled", "sync_header_vct_repair_scheduled_total"),
    ("admitted", "sync_header_vct_repair_admitted_total"),
    ("context unavailable", "sync_header_vct_repair_context_unavailable_total"),
    ("timed out", "sync_header_vct_repair_timed_out_total"),
    ("resource stalled", "sync_header_vct_repair_resource_stalled_total"),
)
SHARED_REPAIR_METRICS = (
    ("vct stalled", "state_vct_root_stalled_height"),
    ("vct retries", "state_vct_root_retry_count"),
    ("sweep", "state_vct_aux_sweep_frontier_height"),
    ("repair unavailable", "sync_header_vct_repair_context_unavailable_total"),
    ("repair timed out", "sync_header_vct_repair_timed_out_total"),
    ("repair resource stalled", "sync_header_vct_repair_resource_stalled_total"),
)


@dataclass(frozen=True)
class Fleet:
    name: str
    url: str
    dashboard_url: str
    difficulty_monitor: bool = False


@dataclass(frozen=True)
class SharedTip:
    height: int
    block_hash: str
    bad_since: float
    node_names: tuple[str, ...]


@dataclass(frozen=True)
class NodeObservation:
    name: str
    row: dict[str, Any]
    condition: str
    bad_since: float
    threshold: float
    height: int | None
    block_hash: str


@dataclass(frozen=True)
class ReleaseState:
    """One published release-state pointer to watch.

    The generator is a single unmonitored host on a daily timer, and the artifact it
    publishes is what every consumer actually reads. Watching the artifact rather than
    the unit catches a timer that silently stopped firing, a host that vanished, and a
    bundle that published successfully while missing a file — none of which a
    systemd OnFailure would see.
    """

    name: str
    url: str
    stale_after: float
    required_files: tuple[str, ...]


@dataclass(frozen=True)
class PagedIncident:
    """One watchdog incident that also pages through PagerDuty.

    `conditions` are the alerting conditions that open a page (empty means any).
    With `resolve_on_ok_only`, a page closes only once the incident is back to
    `ok`, so a divergence that turns into lost visibility keeps its page open.
    """

    bucket: str
    key: str
    conditions: frozenset[str]
    resolve_on_ok_only: bool
    dedup_key: str
    component: str


PAGED_INCIDENTS = (
    PagedIncident(
        "mac_comparison", "mainnet",
        frozenset({"tree_mismatch", "chain_disagreement"}), True,
        "zakura/mainnet/mac-comparison", "mac-cranelift-comparison",
    ),
    PagedIncident(
        "mac_forks", "mainnet", frozenset({"fork"}), True,
        "zakura/mainnet/mac-fork", MAC_NODE_NAME,
    ),
    # A shared stall entry stays `stalled` while a majority shares a tip, so only
    # `alerting` marks the incident; Slack's recovery also resolves the page.
    PagedIncident(
        "shared_stalls", "mainnet", frozenset(), False,
        "zakura/mainnet/shared-stall", "fleet",
    ),
)


def load_release_state(config_path: Path) -> list[ReleaseState]:
    with config_path.open("rb") as config_file:
        data = tomllib.load(config_file)

    targets = []
    seen = set()
    for raw in data.get("release_state", []):
        for required in ("name", "url"):
            if required not in raw:
                raise SystemExit(
                    f"release_state missing required field '{required}': {raw}"
                )

        name = str(raw["name"])
        if name in seen:
            raise SystemExit(f"duplicate release_state name: {name}")
        seen.add(name)

        # Defaults match the importer: fetch-release-state.py rejects a bundle older
        # than 48h, so alerting at the same threshold fires before the weekly import
        # would refuse it rather than after.
        targets.append(
            ReleaseState(
                name=name,
                url=str(raw["url"]),
                stale_after=float(raw.get("stale_after", 172800)),
                required_files=tuple(
                    raw.get(
                        "required_files",
                        [
                            "main-checkpoints.txt",
                            "mainnet-frontier.bin",
                            "mainnet-treestate-subtrees.bin",
                            "mainnet-frontier-grid.bin",
                        ],
                    )
                ),
            )
        )

    return targets


def load_fleets(config_path: Path) -> list[Fleet]:
    with config_path.open("rb") as config_file:
        data = tomllib.load(config_file)

    fleets = []
    seen = set()
    for raw in data.get("fleets", []):
        for required in ("name", "url"):
            if required not in raw:
                raise SystemExit(f"fleet missing required field '{required}': {raw}")

        name = str(raw["name"])
        if name in seen:
            raise SystemExit(f"duplicate fleet name: {name}")
        seen.add(name)

        url = str(raw["url"])
        dashboard_url = str(raw.get("dashboard_url") or url.removesuffix("/data"))
        difficulty_monitor = raw.get("difficulty_monitor", False)
        if type(difficulty_monitor) is not bool or (difficulty_monitor and name != "mainnet"):
            raise SystemExit("difficulty_monitor must be a boolean enabled only for mainnet")
        fleets.append(Fleet(name=name, url=url, dashboard_url=dashboard_url,
                            difficulty_monitor=difficulty_monitor))

    if not fleets:
        raise SystemExit(f"no [[fleets]] defined in {config_path}")

    return fleets


def node_state_key(fleet_name: str, node_name: str) -> str:
    """Return the canonical fleet/node incident identity."""
    return f"{fleet_name}/{node_name}"


def fetch_json(url: str, timeout: float) -> dict[str, Any]:
    # A User-Agent is required, not cosmetic: the dashboard on loopback does not care,
    # but the public release-state origin sits behind an edge that answers urllib's
    # default agent with 403. Without this the release-state check reports
    # "unreachable" forever instead of watching the artifact.
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "zakura-cluster-watchdog",
        },
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        body = response.read(4 * 1024 * 1024 + 1)
    if len(body) > 4 * 1024 * 1024:
        raise ValueError("monitoring JSON response exceeds 4 MiB")

    decoded = json.loads(body.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError(f"expected JSON object from {url}")
    return decoded


def coerce_float(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (OverflowError, TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def coerce_height(value: object) -> int | None:
    height = coerce_float(value)
    if height is None or height < 0 or not height.is_integer():
        return None
    return int(height)


def format_duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds}s"

    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m" if seconds == 0 else f"{minutes}m {seconds}s"

    hours, minutes = divmod(minutes, 60)
    return f"{hours}h" if minutes == 0 else f"{hours}h {minutes}m"


def format_metric(value: object) -> str | None:
    number = coerce_float(value)
    if number is None or not math.isfinite(number):
        return None
    if number.is_integer():
        return str(int(number))
    return f"{number:.2f}".rstrip("0").rstrip(".")


def named_metrics(
    source: dict[str, Any], fields: tuple[tuple[str, str], ...]
) -> str:
    values = []
    for label, key in fields:
        value = format_metric(source.get(key))
        if value is not None:
            values.append(f"{label} {value}")
    return " | ".join(values)


def slack_block_hash(value: object) -> str:
    block_hash = validated_block_hash(value)
    if block_hash is not None:
        return block_hash

    preview = slack_plain_text(normalized_block_hash(value), MAX_BLOCK_HASH_CHARS)
    return f"invalid ({preview or 'missing'})"


def alert_metrics(row: dict[str, Any]) -> tuple[dict[str, Any], bool | None]:
    diagnostics = row.get("alert_diagnostics")
    if not isinstance(diagnostics, dict):
        return {}, None
    metrics = diagnostics.get("metrics")
    if not isinstance(metrics, dict):
        metrics = {}
    available = diagnostics.get("metrics_available")
    return metrics, available if isinstance(available, bool) else None


def metrics_availability_marker(
    metrics: dict[str, Any], available: bool | None
) -> str:
    if available is False:
        return "metrics unavailable"
    if available is None:
        return "metrics absent"
    if not metrics:
        return "metrics empty"
    return "metrics ok"


def node_diagnostic_lines(row: dict[str, Any]) -> list[str]:
    identity = named_metrics(
        row,
        (
            ("headers", "headers"),
            ("header lag", "header_lag"),
            ("peers", "peer_count"),
        ),
    )
    commit = slack_plain_text(row.get("commit"), 12)
    version = slack_plain_text(row.get("version"), 64)
    build = " | ".join(
        value
        for value in (
            f"commit {commit}" if commit else "",
            f"version {version}" if version else "",
        )
        if value
    )
    metrics, available = alert_metrics(row)
    pipeline = named_metrics(metrics, STALL_PIPELINE_METRICS)
    phase = coerce_float(metrics.get("sync_zakura_apply_phase"))
    phase_name = {0: "bootstrap", 1: "native", 2: "draining", 3: "fallback", 4: "failed"}.get(phase)
    if phase_name:
        pipeline = " | ".join(value for value in (pipeline, f"apply phase {phase_name}") if value)
    repair = named_metrics(metrics, STALL_REPAIR_METRICS)

    lines = []
    if identity or build:
        lines.append("node: " + " | ".join(value for value in (identity, build) if value))
    if pipeline:
        lines.append(f"pipeline: {pipeline}")
    if repair:
        lines.append(f"repair: {repair}")
    if not pipeline and not repair:
        if available is False:
            lines.append("metrics: unavailable")
        elif available is None:
            lines.append("metrics: absent from fleet snapshot")
        else:
            lines.append("metrics: no alert diagnostics emitted")
    return lines


def mac_recovery_ready(entry, now, good):
    """Require three distinct fresh good samples spanning a minute."""
    if not good:
        entry.pop("mac_recovery", None)
        return False
    sample = entry.setdefault("mac_recovery", {"since": now, "last": now, "count": 0})
    if now - sample["last"] > 90:
        sample.update(since=now, count=0)
    if sample["count"] and now <= sample["last"]:
        return False
    sample["last"] = now
    sample["count"] += 1
    return sample["count"] >= 3 and now - sample["since"] >= 60


def pagerduty_routing_key() -> str:
    """Return the Events API v2 integration key for the Zakura mainnet service."""
    return os.environ.get("PAGERDUTY_ROUTING_KEY", "")


def post_pagerduty(event: dict[str, Any], args: argparse.Namespace) -> bool:
    """Enqueue one Events API v2 event; the dedup key makes resends idempotent."""
    if args.dry_run:
        print(f"dry-run PagerDuty event:\n{json.dumps(event, indent=2, sort_keys=True)}\n")
        return True

    routing_key = pagerduty_routing_key()
    if not routing_key:
        return False

    payload = json.dumps({**event, "routing_key": routing_key}).encode("utf-8")
    request = urllib.request.Request(
        PAGERDUTY_EVENTS_URL,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=args.slack_timeout) as response:
            response.read(4096)
    except (OSError, urllib.error.URLError):
        print("PagerDuty event post failed: transport error", file=sys.stderr)
        return False

    if response.status != 202:
        print(
            f"PagerDuty event post failed: status={response.status} "
            "response rejected",
            file=sys.stderr,
        )
        return False

    return True


def incident_entry(state: dict[str, Any], bucket: str, key: str) -> dict[str, Any] | None:
    """Prefer a fleet's undelivered candidate so a Slack outage cannot block a page."""
    pending = state.get("pending_delivery", {}).get(key)
    if isinstance(pending, dict):
        candidate = pending.get("state", {})
        if isinstance(candidate, dict) and bucket in candidate:
            entry = candidate[bucket].get(key)
            return entry if isinstance(entry, dict) else None
    entry = state.get(bucket, {}).get(key)
    return entry if isinstance(entry, dict) else None


def pagerduty_decision(incident: PagedIncident, entry: dict[str, Any] | None) -> str | None:
    """Return `trigger`, `resolve`, or None to leave the page as it is."""
    if entry is None:
        # No evidence either way, e.g. after a state reset; a human can resolve.
        return None
    condition = entry.get("condition")
    if entry.get("alerting"):
        if not incident.conditions or condition in incident.conditions:
            return "trigger"
        return None
    if incident.resolve_on_ok_only and condition != "ok":
        return None
    return "resolve"


def pagerduty_trigger_event(incident: PagedIncident, entry: dict[str, Any]) -> dict[str, Any]:
    condition = bounded_text(entry.get("condition"), MAX_ALERT_STATUS_CHARS)
    height = coerce_height(entry.get("event_height", entry.get("alert_height")))
    nodes = entry.get("node_names")
    if incident.bucket == "mac_comparison":
        summary = f"Zakura mainnet: Mac/Linux compiler comparison {condition}"
    elif incident.bucket == "mac_forks":
        summary = f"Zakura mainnet: {MAC_NODE_NAME} forked more than 10 blocks from the fleet"
    else:
        summary = (
            f"Zakura mainnet: fleet-wide stall at height "
            f"{height if height is not None else '-'} "
            f"({len(nodes) if isinstance(nodes, list) else '?'} nodes)"
        )

    details: dict[str, Any] = {"condition": condition}
    bad_since = coerce_float(entry.get("bad_since"))
    if bad_since is not None:
        details["bad_since"] = datetime.datetime.fromtimestamp(
            bad_since, datetime.timezone.utc
        ).isoformat()
    if height is not None:
        details["height"] = height
    if isinstance(nodes, list):
        details["nodes"] = [
            bounded_text(name, MAX_ALERT_NAME_CHARS)
            for name in nodes[:MAX_DECISION_ROWS]
        ]
    return {
        "event_action": "trigger",
        "dedup_key": incident.dedup_key,
        "payload": {
            "summary": bounded_text(summary, MAX_PAGERDUTY_SUMMARY_CHARS),
            "source": "zakura-fleet-watchdog",
            "severity": "critical",
            "component": incident.component,
            "group": "zakura-mainnet",
            "custom_details": details,
        },
        "links": [{"href": MAINNET_DASHBOARD_URL, "text": "Zakura mainnet dashboard"}],
    }


def node_condition(
    row: dict[str, Any],
    now: float,
    grace_since: float,
    args: argparse.Namespace,
) -> tuple[str, float, float]:
    health = str(row.get("health") or "unknown")
    seconds_since_advanced = coerce_float(row.get("seconds_since_advanced"))

    if health == "starting" and now - grace_since < args.starting_grace:
        return ("ok", now, 0)

    if health in DOWN_HEALTH:
        threshold = 180.0 if row.get("name") == MAC_NODE_NAME else args.down_after
        if (
            health == "rpc_error"
            and row.get("name") == "zcashd-compat"
            and row.get("rpc_warmup") is True
        ):
            threshold = max(threshold, compat.ZCASHD_WARMUP_SECONDS)
        return ("down", now, threshold)

    if (
        seconds_since_advanced is not None
        and seconds_since_advanced >= args.stalled_after
    ):
        return ("stalled", now - seconds_since_advanced, args.stalled_after)

    return ("ok", now, 0)


def tip_is_observable(row: dict[str, Any]) -> bool:
    health = str(row.get("health") or "unknown")
    return health not in DOWN_HEALTH and health != "starting"


def normalized_block_hash(value: object) -> str:
    return str(value or "").strip().casefold()


def validated_block_hash(value: object) -> str | None:
    block_hash = normalized_block_hash(value)
    if (
        block_hash
        and len(block_hash) <= MAX_BLOCK_HASH_CHARS
        and all(character in "0123456789abcdef" for character in block_hash)
    ):
        return block_hash
    return None


def tip_is_verifiable(row: dict[str, Any]) -> bool:
    return (
        tip_is_observable(row)
        and coerce_height(row.get("height")) is not None
        and validated_block_hash(row.get("block_hash")) is not None
        and coerce_float(row.get("seconds_since_advanced")) is not None
    )


def ancestor_at(row: dict[str, Any], height: int) -> str | None:
    """Return a depth-keyed ancestor; None is unsampled, an empty string invalid."""
    tip = coerce_height(row.get("height"))
    if tip is None or tip < height:
        return None
    distance = tip - height
    if distance == 0:
        return validated_block_hash(row.get("block_hash"))
    ancestors = row.get("ancestor_hashes")
    value = ancestors.get(str(distance)) if isinstance(ancestors, dict) else None
    if distance == 1:
        value = row.get("previous_hash") or value
    return None if value is None else validated_block_hash(value) or ""


def shared_stall_candidate(
    rows: list[dict[str, Any]],
    now: float,
) -> SharedTip | None:
    """Group a strict majority at the highest observable tip, leaving laggards out.

    Incomplete observations or competing hashes at that height prevent grouping.
    Agreement is not proof of network health; the shared stall timer still applies.
    """
    observed: list[tuple[int, str, float, str]] = []

    for row in rows:
        if not tip_is_observable(row):
            continue

        height = coerce_height(row.get("height"))
        block_hash = validated_block_hash(row.get("block_hash"))
        seconds_since_advanced = coerce_float(row.get("seconds_since_advanced"))
        node_name = str(row.get("name") or "unknown")
        if height is None or block_hash is None or seconds_since_advanced is None:
            return None
        observed.append((height, block_hash, now - seconds_since_advanced, node_name))

    if len(observed) < 2 or len({item[3] for item in observed}) != len(observed):
        return None

    highest = max(item[0] for item in observed)
    participants = [item for item in observed if item[0] == highest]
    if len(participants) * 2 <= len(observed):
        return None
    if len({item[1] for item in participants}) != 1:
        return None

    height, block_hash, *_rest = participants[0]
    return SharedTip(
        height=height,
        block_hash=block_hash,
        # The shared interval starts when the last node reached this tip.
        bad_since=max(bad_since for _height, _hash, bad_since, _name in participants),
        node_names=tuple(name for _height, _hash, _bad_since, name in participants),
    )


def classify_node_observations(
    rows: list[dict[str, Any]],
    now: float,
    grace_since: float,
    args: argparse.Namespace,
) -> tuple[NodeObservation, ...]:
    observations = []
    for row in rows:
        condition, bad_since, threshold = node_condition(
            row, now, grace_since, args
        )
        observations.append(
            NodeObservation(
                name=str(row.get("name") or "unknown"),
                row=row,
                condition=condition,
                bad_since=bad_since,
                threshold=threshold,
                height=coerce_height(row.get("height")),
                block_hash=validated_block_hash(row.get("block_hash")) or "",
            )
        )
    return tuple(observations)


def stall_cleared(entry: dict[str, Any], height: float | None) -> bool:
    """True when a stalled alert may be retired.

    A stall is only over once the node is strictly higher than it was when the
    alert fired. The dashboard's stall timer lives in memory, so any restart
    reports every node as freshly advanced and would otherwise clear the alert
    at an unchanged height.
    """
    if entry.get("condition") != "stalled":
        return True
    alert_height = coerce_float(entry.get("alert_height"))
    if alert_height is None:
        return True
    return height is not None and height > alert_height


def update_alert_state(
    state_bucket: dict[str, Any],
    key: str,
    condition: str,
    bad_since: float,
    threshold: float,
    alert_text: str,
    recovery_text: str,
    now: float,
    suppressed: bool,
    args: argparse.Namespace,
    height: float | None = None,
    log_suppressed: bool = True,
    notify: Callable[[str, argparse.Namespace], bool] | None = None,
) -> None:
    """Advance an incident only when its notifier accepts the transition.

    A planning notifier may accept into prospective state; the caller must then
    checkpoint and deliver that plan before committing the incident state.
    """
    notify = notify or post_slack
    entry = state_bucket.get(key, {"condition": "ok", "alerting": False})
    was_alerting = bool(entry.get("alerting"))

    if condition == "ok":
        if was_alerting:
            if not stall_cleared(entry, height):
                # Keep the alert latched; the timer reset but the node did not move.
                anchor = coerce_float(entry.get("alert_height"))
                if height is not None and anchor is not None and height < anchor:
                    # The node was wiped, rolled back, or restarted onto a shorter
                    # chain. Follow it down: anchored at the old tip the alert could
                    # only clear once it re-synced past it, so a node that was fixed
                    # by a resync would never post a recovery.
                    entry = {**entry, "alert_height": height}
                    if "event_height" in entry:
                        entry["event_height"] = height
                state_bucket[key] = entry
                return
            if notify(recovery_text, args):
                state_bucket[key] = {"condition": "ok", "alerting": False}
            return

        state_bucket[key] = {"condition": "ok", "alerting": False}
        return

    if entry.get("condition") == condition:
        previous_bad_since = coerce_float(entry.get("bad_since"))
        if previous_bad_since is not None:
            bad_since = min(previous_bad_since, bad_since)
        alerting = was_alerting
    else:
        alerting = False

    age = now - bad_since
    next_entry = {
        "condition": condition,
        "bad_since": bad_since,
        "alerting": alerting,
        "last_seen": now,
    }

    if alerting:
        anchor = entry.get("alert_height")
        if anchor is None and condition == "stalled":
            # The alert fired on a sample with no usable height, so it has nothing
            # to compare against and would clear on the first reset timer. Anchor
            # on the first sample that does report one.
            anchor = height
        if anchor is not None:
            next_entry["alert_height"] = anchor

    if not alerting and age >= threshold:
        if suppressed:
            if log_suppressed:
                print(f"suppressed alert for {key}: {condition} for {format_duration(age)}")
        elif notify(alert_text, args):
            next_entry["alerting"] = True
            next_entry["last_alert_at"] = now
            if condition == "stalled" and height is not None:
                # Anchor recovery to this height, not to the dashboard's timer.
                next_entry["alert_height"] = height

    state_bucket[key] = next_entry


def node_alert_text(fleet: Fleet, row: dict[str, Any], condition: str, age: float) -> str:
    fleet_name = slack_identity(fleet.name, MAX_ALERT_NAME_CHARS, "unknown")
    name = slack_identity(row.get("name"), MAX_ALERT_NAME_CHARS, "unknown")
    health = slack_identity(row.get("health"), MAX_ALERT_STATUS_CHARS, "unknown")
    height = coerce_height(row.get("height"))
    detail = slack_plain_text(row.get("detail") or "no detail", MAX_NODE_DETAIL_CHARS)
    height_text = str(height) if height is not None else "-"

    lines = [
        f":rotating_light: *Zakura {fleet_name}* - `{name}` {condition} "
        f"for {format_duration(age)}",
        f"health: {health} - height: {height_text} - detail: {detail}",
        *node_diagnostic_lines(row),
        f"dashboard: {slack_dashboard_url(fleet.dashboard_url)}",
    ]
    return "\n".join(lines)


def node_recovery_text(fleet: Fleet, row: dict[str, Any], previous: dict[str, Any]) -> str:
    fleet_name = slack_identity(fleet.name, MAX_ALERT_NAME_CHARS, "unknown")
    name = slack_identity(row.get("name"), MAX_ALERT_NAME_CHARS, "unknown")
    condition = slack_identity(
        previous.get("condition"), MAX_ALERT_STATUS_CHARS, "unhealthy"
    )
    health = slack_identity(row.get("health"), MAX_ALERT_STATUS_CHARS, "unknown")
    height = coerce_height(row.get("height"))
    height_text = str(height) if height is not None else "-"

    if row.get("health") == "healthy":
        status = (
            f":white_check_mark: *Zakura {fleet_name}* - `{name}` "
            f"recovered from {condition}"
        )
    else:
        status = (
            f":warning: *Zakura {fleet_name}* - `{name}` condition changed "
            f"from {condition}; current health: {health}"
        )
    return (
        f"{status}\n"
        f"health: {health} - height: {height_text}\n"
        f"dashboard: {slack_dashboard_url(fleet.dashboard_url)}"
    )


def fleet_alert_text(fleet: Fleet, error: Exception, age: float) -> str:
    fleet_name = slack_identity(fleet.name, MAX_ALERT_NAME_CHARS, "unknown")
    return (
        f":rotating_light: *Zakura {fleet_name}* dashboard unavailable "
        f"for {format_duration(age)}\n"
        f"endpoint: {slack_dashboard_url(fleet.url)}\n"
        f"error: {slack_plain_text(error, MAX_ALERT_ERROR_CHARS)}"
    )


def fleet_recovery_text(fleet: Fleet, previous: dict[str, Any]) -> str:
    fleet_name = slack_identity(fleet.name, MAX_ALERT_NAME_CHARS, "unknown")
    condition = slack_identity(
        previous.get("condition"), MAX_ALERT_STATUS_CHARS, "unreachable"
    )
    return (
        f":white_check_mark: *Zakura {fleet_name}* dashboard recovered "
        f"from {condition}\n"
        f"endpoint: {slack_dashboard_url(fleet.url)}"
    )


def shared_stall_alert_text(
    fleet: Fleet,
    height: float,
    block_hash: str,
    node_count: int,
    age: float,
    rows: list[dict[str, Any]],
) -> str:
    fleet_name = slack_identity(fleet.name, MAX_ALERT_NAME_CHARS, "unknown")
    lines = [
        f":rotating_light: *Zakura {fleet_name}* observed tip has not advanced "
        f"for {format_duration(age)}",
        f"{node_count} nodes agree at height {int(height)}",
        f"tip hash: {slack_block_hash(block_hash)}",
        "Fleet agreement does not rule out a shared sync failure.",
    ]
    for row in rows[:MAX_SHARED_DIAGNOSTIC_ROWS]:
        summary = named_metrics(
            row,
            (
                ("height", "height"),
                ("headers", "headers"),
                ("header lag", "header_lag"),
                ("peers", "peer_count"),
            ),
        )
        metrics, available = alert_metrics(row)
        pipeline = named_metrics(
            metrics,
            (
                ("checkpoint", "checkpoint_verified_height"),
                ("network tip", "sync_estimated_network_tip_height"),
                ("distance", "sync_estimated_distance_to_tip"),
                ("applying", "sync_block_applying"),
                ("outstanding", "sync_block_outstanding"),
                ("missing", "sync_block_missing_bodies"),
            ),
        )
        repair = named_metrics(metrics, SHARED_REPAIR_METRICS)
        commit = slack_plain_text(row.get("commit"), 12)
        summary = " | ".join(
            value
            for value in (
                summary,
                metrics_availability_marker(metrics, available),
                pipeline,
                repair,
                f"commit {commit}" if commit else "",
            )
            if value
        )
        name = slack_identity(row.get("name"), MAX_ALERT_NAME_CHARS, "unknown")
        lines.append(f"- {name}: {summary or 'no diagnostics'}")
    hidden = max(0, node_count - MAX_SHARED_DIAGNOSTIC_ROWS)
    if hidden:
        lines.append(f"- {hidden} more participating nodes not shown")
    lines.append(f"dashboard: {slack_dashboard_url(fleet.dashboard_url)}")
    return "\n".join(lines)


def shared_stall_recovery_text(
    fleet: Fleet, height: float | None, detail: str = "network height advanced"
) -> str:
    fleet_name = slack_identity(fleet.name, MAX_ALERT_NAME_CHARS, "unknown")
    height_text = str(int(height)) if height is not None else "-"
    if detail == "network height advanced":
        status, summary = ":white_check_mark:", "shared stall cleared"
    else:
        status, summary = ":information_source:", "shared stall tracking changed"
    return (
        f"{status} *Zakura {fleet_name}* {summary}\n"
        f"detail: {detail}\n"
        f"height: {height_text}\n"
        f"dashboard: {slack_dashboard_url(fleet.dashboard_url)}"
    )


def duplicate_stall_recovery_text(
    fleet: Fleet,
    duplicate_name: object,
    owner_name: object,
    height: object,
) -> str:
    fleet_name = slack_identity(fleet.name, MAX_ALERT_NAME_CHARS, "unknown")
    duplicate = slack_identity(duplicate_name, MAX_ALERT_NAME_CHARS, "unknown")
    owner = slack_identity(owner_name, MAX_ALERT_NAME_CHARS, "unknown")
    height_value = coerce_height(height)
    height_text = str(height_value) if height_value is not None else "-"
    return (
        f":information_source: *Zakura {fleet_name}* - `{duplicate}` "
        "duplicate stall alert cleared\n"
        f"detail: `{owner}` continues to represent the shared incident\n"
        f"height: {height_text}\n"
        f"dashboard: {slack_dashboard_url(fleet.dashboard_url)}"
    )


def validated_fleet_rows(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    rows = snapshot.get("rows")
    if not isinstance(rows, list):
        raise ValueError("dashboard snapshot rows is not a list")
    if not rows:
        raise ValueError("dashboard snapshot has no node rows")
    if any(not isinstance(row, dict) for row in rows):
        raise ValueError("dashboard snapshot contains a non-object node row")

    names = [row.get("name") for row in rows]
    if any(not isinstance(name, str) or not name.strip() for name in names):
        raise ValueError("dashboard snapshot contains a node row without a name")
    if len(set(names)) != len(names):
        raise ValueError("dashboard snapshot contains duplicate node names")
    return rows


def snapshot_last_poll(snapshot: dict[str, Any]) -> float | None:
    if "last_poll" not in snapshot:
        # Dashboards deployed before the atomic diagnostic payload omitted this
        # field. Accept them during a rolling upgrade.
        return None
    last_poll = coerce_float(snapshot.get("last_poll"))
    if last_poll is None:
        raise ValueError("dashboard snapshot has no valid last_poll timestamp")
    return last_poll


def release_state_condition(
    target: ReleaseState, pointer: dict[str, Any], meta: dict[str, Any], now: float
) -> tuple[str, str]:
    """Classify a published release state, returning (condition, detail).

    Missing files are reported before staleness because a bundle can be perfectly
    fresh and still useless: that is exactly what a generator exporting from the wrong
    database produces, and no freshness check would notice.
    """

    # An unreadable file list is reported, never skipped. Treating it as a pass would
    # make a pointer with no usable meta_url, or a meta fetch that half-failed, look
    # exactly like a healthy bundle — the one outcome monitoring must never produce.
    files = meta.get("files")
    if not isinstance(files, dict):
        return "unreadable", "meta.files is missing or not an object"

    missing = [name for name in target.required_files if name not in files]
    if missing:
        return "incomplete", "missing " + ", ".join(sorted(missing))

    generated_at = pointer.get("generated_at")
    age = pointer_age_seconds(generated_at, now)
    if age is None:
        return "unreadable", f"unparsable generated_at: {generated_at!r}"
    if age > target.stale_after:
        return "stale", f"published {format_duration(age)} ago"

    return "ok", ""


def pointer_age_seconds(generated_at: Any, now: float) -> float | None:
    if not isinstance(generated_at, str):
        return None
    try:
        stamp = datetime.datetime.fromisoformat(generated_at.replace("Z", "+00:00"))
    except ValueError:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=datetime.timezone.utc)
    return now - stamp.timestamp()


def release_state_alert_text(
    target: ReleaseState, condition: str, detail: str, height: Any
) -> str:
    target_name = slack_identity(target.name, MAX_ALERT_NAME_CHARS, "unknown")
    condition_text = slack_identity(condition, MAX_ALERT_STATUS_CHARS, "unhealthy")
    height_text = slack_plain_text(
        height if height is not None else "-", MAX_ALERT_STATUS_CHARS
    )
    return (
        f":rotating_light: *Zakura {target_name} release state* {condition_text}\n"
        f"{slack_plain_text(detail, MAX_ALERT_ERROR_CHARS)}\n"
        f"pointer: {slack_dashboard_url(target.url)}\n"
        f"height: {height_text}"
    )


def release_state_recovery_text(target: ReleaseState, previous: dict[str, Any]) -> str:
    target_name = slack_identity(target.name, MAX_ALERT_NAME_CHARS, "unknown")
    condition = slack_identity(
        previous.get("condition"), MAX_ALERT_STATUS_CHARS, "unhealthy"
    )
    return (
        f":white_check_mark: *Zakura {target_name} release state* recovered "
        f"from {condition}\n"
        f"pointer: {slack_dashboard_url(target.url)}"
    )


def record_decision(
    state: dict[str, Any], fleet: Fleet, rows: list[dict[str, Any]],
    common: SharedTip | None, grace: set[str], now: float,
) -> None:
    """Retain bounded, credential-free evidence when grouping or grace changes."""
    observed = [row for row in rows if tip_is_observable(row)]
    if any(not tip_is_verifiable(row) for row in observed):
        reason = "incomplete tip evidence"
    elif len(observed) < 2:
        reason = "fewer than two observable nodes"
    elif common is not None:
        reason = "shared highest tip"
    else:
        highest = max(coerce_height(row["height"]) for row in observed)
        tips = [row for row in observed if coerce_height(row["height"]) == highest]
        reason = (
            "conflicting highest hashes"
            if len({validated_block_hash(row["block_hash"]) for row in tips}) > 1
            else "no strict majority at highest tip"
        )
    decision = {
        "reason": reason,
        "shared_nodes": [
            bounded_text(name, MAX_ALERT_NAME_CHARS)
            for name in common.node_names[:MAX_DECISION_ROWS]
        ] if common else [],
        "grace_nodes": [
            bounded_text(name, MAX_ALERT_NAME_CHARS)
            for name in sorted(grace)[:MAX_DECISION_ROWS]
        ],
        "tips": [
            [coerce_height(row.get("height")), validated_block_hash(row.get("block_hash"))]
            for row in rows[:MAX_DECISION_ROWS]
        ],
    }
    history = state.setdefault("decisions", {}).setdefault(fleet.name, [])
    if history and history[-1]["decision"] == decision:
        return
    history.append({
        "at": now, "decision": decision, "total_rows": len(rows),
        "rows": [{
            "name": bounded_text(row.get("name"), MAX_ALERT_NAME_CHARS),
            "health": bounded_text(row.get("health"), MAX_ALERT_STATUS_CHARS),
            "height": coerce_height(row.get("height")),
            "block_hash": validated_block_hash(row.get("block_hash")),
            "seconds_since_advanced": coerce_float(row.get("seconds_since_advanced")),
        } for row in rows[:MAX_DECISION_ROWS]],
    })
    del history[:-MAX_DECISION_HISTORY]


def run_comparison(command):
    """Bound and reap both the comparison process and its SSH child."""
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          user="zakura-mac-verifier", start_new_session=True) as process:
        failure = None
        try:
            code = process.wait(timeout=15)
        except subprocess.TimeoutExpired as error:
            failure = error
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            code = process.wait()
        raw = process.stdout.read(4097)
        try:
            if len(raw) > 4096:
                raise ValueError("oversized comparison outcome")
            outcome = json.loads(raw)
            if not isinstance(outcome, dict):
                raise ValueError("malformed comparison outcome")
        except (ValueError, TypeError):
            if failure is not None:
                raise failure
            raise ValueError("comparison outcome unavailable") from None
        # A confirmed result emitted before persistence remains actionable even
        # when a later write fails or the bounded child has to be killed.
        if outcome.get("condition") == "tree_mismatch":
            return outcome
        if failure is not None:
            raise failure
        if code:
            raise subprocess.CalledProcessError(code, command)
        return outcome


class Watchdog:
    def __init__(
        self,
        fleets: list[Fleet],
        args: argparse.Namespace,
        release_state: list[ReleaseState] | None = None,
        checkpoint: Callable[[dict[str, Any]], None] | None = None,
        compatibility: list[monitor.ProbeWorker] | None = None,
        nu7_dashboard: list[nu7.Target] | None = None,
    ):
        self.notify = lambda text, args: post_slack(text, args)
        self.checkpoint = checkpoint or (lambda state: None)
        self.fleets = fleets
        self.release_state = release_state or []
        self.compatibility = compatibility or []
        self.nu7_dashboard = nu7_dashboard or []
        self.args = args
        self.started_at = time.time()
        self.fetch_recovered_at: dict[str, float] = {}
        self.pagerduty_key_warned = False

    def run_once(self, state: dict[str, Any]) -> None:
        now = time.time()
        suppressed_until = suppression_until(self.args.suppression_file)
        suppressed = suppressed_until is not None and suppressed_until > now

        for fleet in self.fleets:
            pending = state.setdefault("pending_delivery", {})
            candidate = (
                copy.deepcopy(pending[fleet.name]["state"])
                if fleet.name in pending else self.fleet_state(state, fleet)
            )
            messages: list[str] = []
            self.notify = lambda text, _args: (messages.append(text), True)[1]
            try:
                self.observe_fleet(candidate, fleet, now, suppressed)
            finally:
                self.notify = lambda text, args: post_slack(text, args)
            if messages or fleet.name in pending:
                queue_transitions(
                    state, "pending_delivery", fleet.name, messages, candidate, now
                )
                if not suppressed:
                    self.deliver_batch(state, fleet)
            else:
                self.commit_fleet_state(state, fleet, candidate)

        for target in self.nu7_dashboard:
            self.handle_nu7_dashboard(state, target, time.time(), suppressed)

        for target in self.release_state:
            self.handle_release_state(state, target, now, suppressed)

        if getattr(self.args, "mac_comparison", None):
            self.handle_mac_comparison(state, now, suppressed)

        # Fleet-wide deploy suppression deliberately does not reach this lane:
        # only a zakurad-compat restart, reported by the probe, mutes it.
        for worker in self.compatibility:
            self.handle_compatibility(state, worker)

        self.reconcile_pagerduty(state, now, suppressed)

    def handle_nu7_dashboard(
        self, state: dict[str, Any], target: nu7.Target, now: float, suppressed: bool
    ) -> None:
        """Plan endpoint transitions using the shared durable Slack queue."""
        queue = "nu7_dashboard_pending_delivery"
        pending = state.setdefault(queue, {})
        bucket = state.setdefault("nu7_dashboard", {})
        candidate = copy.deepcopy(
            pending[target.name]["state"] if target.name in pending else bucket.get(target.name, {})
        )
        try:
            snapshot = fetch_json(target.url, self.args.request_timeout)
            result = nu7.failure(snapshot, now, self.args.dashboard_down_after)
        except Exception as error:
            # Remote error text can contain response bodies or credentials.
            result = (f"dashboard request failed ({type(error).__name__})", now)
        reason, bad_since = result if result is not None else ("", now)
        previous_since = coerce_float(candidate.get("bad_since"))
        if result is not None and candidate.get("condition") == "failing" and previous_since is not None:
            bad_since = min(bad_since, previous_since)
        name = slack_identity(target.name, MAX_ALERT_NAME_CHARS, "unknown")
        endpoint = slack_dashboard_url(target.url)
        messages: list[str] = []
        planned = {target.name: candidate}
        update_alert_state(
            planned, target.name, "failing" if result is not None else "ok",
            bad_since, self.args.dashboard_down_after,
            f":rotating_light: *Zakura {name}* dashboard unavailable for {format_duration(now - bad_since)}\n"
            f"reason: {reason}\nendpoint: {endpoint}\n"
            f"dashboard: {slack_dashboard_url(target.dashboard_url)}",
            f":white_check_mark: *Zakura {name}* dashboard recovered; data is fresh\nendpoint: {endpoint}",
            now, suppressed, self.args,
            notify=lambda text, _args: (messages.append(text), True)[1],
        )
        candidate = planned[target.name]
        if messages or target.name in pending:
            queue_transitions(state, queue, target.name, messages, candidate, now, title=None)
            if not suppressed:
                deliver_pending(
                    state, queue, target.name,
                    post=lambda text: post_slack(text, self.args),
                    commit=lambda entry: bucket.__setitem__(target.name, entry),
                    checkpoint=self.checkpoint,
                )
        else:
            bucket[target.name] = candidate

    def handle_compatibility(
        self, state: dict[str, Any], worker: monitor.ProbeWorker, now: float | None = None
    ) -> None:
        """Apply a completed compatibility probe through the durable delivery queue.

        The probe itself runs on the worker thread; this never waits for it.
        Suppression pauses queued delivery as well as new transitions. Keep
        honoring the last bounded window during missing or unavailable probes.
        """
        result = worker.poll()
        # Sample after collection: a result may finish while poll is running.
        if now is None:
            now = time.time()
        name = worker.target.name
        pending = state.setdefault(monitor.COMPAT_QUEUE, {})
        if result is None and name not in pending:
            return
        bucket = {
            name: copy.deepcopy(
                pending[name]["state"] if name in pending
                else state.get(monitor.COMPAT_STATE, {}).get(name, {})
            )
        }
        messages: list[str] = []
        if result is not None:
            self.observe_compatibility(
                state, bucket, worker.target, result, now,
                lambda text, _args: (messages.append(text), True)[1],
            )
        if not messages and name not in pending:
            state.setdefault(monitor.COMPAT_STATE, {})[name] = bucket[name]
            return
        queue_transitions(
            state, monitor.COMPAT_QUEUE, name, messages, bucket[name], now,
            title=None,
        )
        record = state.get(monitor.COMPAT_PROBES, {}).get(name, {})
        suppressed_until = coerce_float(record.get("suppressed_until"))
        if suppressed_until is not None and suppressed_until > now:
            self.checkpoint(state)
            return
        deliver_pending(
            state,
            monitor.COMPAT_QUEUE,
            name,
            post=lambda text: post_slack(text, self.args),
            commit=lambda entry: state.setdefault(monitor.COMPAT_STATE, {}).__setitem__(
                name, entry
            ),
            checkpoint=self.checkpoint,
        )

    def observe_compatibility(
        self,
        state: dict[str, Any],
        bucket: dict[str, Any],
        target: monitor.CompatTarget,
        result: monitor.ProbeResult,
        now: float,
        notify: Callable[[str, argparse.Namespace], bool],
    ) -> None:
        """Advance the compatibility incident from one completed probe.

        The first completed failure alerts at once, except that startup gets
        ``ZCASHD_WARMUP_SECONDS`` to end in a pass; a persistent failure,
        whatever its predicate, stays one incident; only a complete, valid pass
        recovers it. While the host reports an active deployment marker, probes
        keep running but no transition is planned, so a failure that outlives
        the marker alerts on the first unsuppressed probe.
        """
        result = monitor.fresh_result(result, now, target.timeout)
        name = target.name
        probes = state.setdefault(monitor.COMPAT_PROBES, {})
        record = probes.setdefault(name, {})
        record["last"] = monitor.probe_record(result)
        record["completed"] = int(record.get("completed", 0)) + 1
        if result.passed:
            record["passed"] = int(record.get("passed", 0)) + 1
            record["last_pass"] = record["last"]
        if not result.valid:
            record["unavailable"] = int(record.get("unavailable", 0)) + 1
        if result.valid:
            if result.suppressed_until is None:
                record.pop("suppressed_until", None)
            else:
                record["suppressed_until"] = result.suppressed_until
        # A pass ends the grace for a requested restart. A zcashd crash after it
        # looks the same to systemd, because zakurad restarts zcashd itself.
        restart_age = result.details.get(compat.RESTART_AGE)
        last_pass = record.get("last_pass", {}).get("observed_at", 0)
        restarting = restart_age is not None and last_pass < result.observed_at - restart_age
        # Count startup during the deployment mute. A change of phase does
        # not restart the timer or resolve an existing incident.
        starting = result.valid and (restarting or result.error_kind in compat.WARMUP_KINDS)
        if starting:
            record.setdefault("warmup_since", now)
        elif result.passed:
            record.pop("warmup_since", None)
        # An unavailable probe cannot read the marker; keep honoring the last
        # bounded window a valid probe reported, never extending it.
        suppressed_until = coerce_float(record.get("suppressed_until"))
        if suppressed_until is not None and suppressed_until > now:
            print(
                f"suppressed compatibility transition for {name}: "
                f"{result.status} {result.predicate} until "
                f"{monitor.iso_time(suppressed_until)}"
            )
            return
        record.pop("suppressed_until", None)
        if starting and now - record["warmup_since"] < compat.ZCASHD_WARMUP_SECONDS:
            return

        previous = dict(bucket.get(name, {}))
        condition = "ok" if result.passed else "failing"
        bad_since = now
        if condition == "failing" and previous.get("condition") == "failing":
            bad_since = coerce_float(previous.get("bad_since")) or now
        update_alert_state(
            bucket,
            name,
            condition,
            bad_since,
            0.0,
            monitor.alert_text(target, result),
            monitor.recovery_text(target, result, previous),
            now,
            False,
            self.args,
            notify=notify,
        )
        entry = bucket[name]
        if condition == "failing":
            entry["predicate"] = (
                previous.get("predicate")
                if previous.get("condition") == "failing" and previous.get("predicate")
                else result.predicate
            )
            entry["last_predicate"] = result.predicate

    def reconcile_pagerduty(self, state: dict[str, Any], now: float, suppressed: bool = False) -> None:
        """Open or resolve pages from the incident state the alert lanes keep.

        Thresholds, deploy suppression, mutes and latching therefore apply
        unchanged. A failed send records nothing and is retried next poll;
        PagerDuty owns re-notification while a page stays open.
        """
        if not self.args.dry_run and not pagerduty_routing_key():
            if not self.pagerduty_key_warned:
                print("PAGERDUTY_ROUTING_KEY is not set; paging disabled", file=sys.stderr)
                self.pagerduty_key_warned = True
            return

        if suppressed:
            return
        pages = state.setdefault("pagerduty", {})
        for incident in PAGED_INCIDENTS:
            if (incident.bucket == "mac_comparison"
                    and not getattr(self.args, "mac_comparison_alerts", True)):
                continue
            bucket = ("mac_comparison_paging" if incident.bucket == "mac_comparison"
                      and "mac_comparison_paging" in state else incident.bucket)
            entry = incident_entry(state, bucket, incident.key)
            decision = pagerduty_decision(incident, entry)
            if decision == "trigger" and incident.dedup_key not in pages:
                if post_pagerduty(pagerduty_trigger_event(incident, entry), self.args):
                    pages[incident.dedup_key] = {
                        "condition": entry.get("condition"),
                        "triggered_at": now,
                    }
            elif decision == "resolve" and incident.dedup_key in pages:
                if post_pagerduty(
                    {"event_action": "resolve", "dedup_key": incident.dedup_key},
                    self.args,
                ):
                    del pages[incident.dedup_key]

    def handle_mac_comparison(self, state, now, suppressed):
        """One bounded child isolates comparison I/O from the other alert lanes."""
        started = time.time()
        condition = "unavailable"
        detail = None
        muted = not self.args.mac_comparison_alerts
        command = [sys.executable, str(self.args.mac_comparison),
                   "--directory", str(self.args.mac_comparison_state),
                   "--receipt", str(self.args.mac_comparison_receipt),
                   "--identity", str(self.args.mac_comparison_identity),
                   "--public-status", str(self.args.mac_comparison_public_status)]
        if not muted:
            command.append("--alerts-enabled")
        try:
            sample = run_comparison(command)
            if (not isinstance(sample, dict)
                    or type(sample.get("sample_time")) not in (int, float)
                    or not started <= sample["sample_time"] <= time.time() + 10):
                raise ValueError("stale comparison outcome")
            if sample.get("condition") in {"matching", "catching_up", "chain_disagreement",
                                           "tree_mismatch", "coverage_gap", "unavailable"}:
                condition = sample["condition"]
                if condition == "unavailable":
                    stage = sample.get("failure_stage")
                    if isinstance(stage, str):
                        detail = COMPARISON_FAILURE_DETAILS.get(stage)
        except subprocess.TimeoutExpired:
            detail = "the comparison process timed out"
        except (OSError, ValueError, TypeError, subprocess.SubprocessError):
            detail = "the comparison process did not return a usable result"
        # Paging latches independently of Slack acceptance, with the same samples,
        # thresholds and mute/suppression rules as the Slack lane.
        self.observe_mac_comparison(state.setdefault("mac_comparison_paging", {}),
                                    condition, now, suppressed or muted, lambda *_: True)
        self.observe_mac_comparison(state.setdefault("mac_comparison", {}),
                                    condition, now, suppressed or muted, self.notify, detail)

    def observe_mac_comparison(self, bucket, condition, now, suppressed, notify, detail=None):
        entry = bucket.get("mainnet", {})
        alert_condition = "ok" if condition == "matching" else condition
        since = entry.get("bad_since", now) if entry.get("condition", "ok") != "ok" else now
        # All bad reasons belong to one continuous incident. Escalation to a
        # confirmed mismatch gets its own immediate notification, once accepted.
        previously_delivered = bool(entry.get("alerting"))
        mismatch_notified = entry.get("mismatch_notified", entry.get("condition") == "tree_mismatch"
                                      and entry.get("alerting", False))
        if alert_condition != "ok":
            entry["condition"] = alert_condition
            if condition == "tree_mismatch" and not mismatch_notified:
                entry["alerting"] = False
            bucket["mainnet"] = entry
        alert_text = "Zakura compiler comparison: " + condition
        if detail:
            alert_text += f" ({detail})"
        update_alert_state(bucket, "mainnet", alert_condition, since,
                           0 if condition == "tree_mismatch" else 180,
                           alert_text,
                           "Zakura compiler comparison recovered: matching blocks and commitment trees",
                           now, suppressed, self.args,
                           notify=(lambda *_: False) if suppressed else notify)
        updated = bucket["mainnet"]
        if updated.get("condition") != "ok":
            updated["mismatch_notified"] = bool(mismatch_notified or (
                condition == "tree_mismatch" and updated.get("alerting")))
            # A failed or muted escalation must retain the earlier delivered
            # incident so matching still sends the owed recovery.
            updated["alerting"] = bool(updated.get("alerting") or previously_delivered)

    @staticmethod
    def fleet_state(state: dict[str, Any], fleet: Fleet) -> dict[str, Any]:
        """Copy only this fleet's state so delivery cannot overwrite another fleet."""
        result = {}
        for bucket in ("nodes", "fleets", "shared_stalls", "propagation", "decisions", "mac_forks", "difficulty"):
            entries = state.get(bucket, {})
            result[bucket] = copy.deepcopy({
                key: value for key, value in entries.items()
                if (key.startswith(f"{fleet.name}/") if bucket == "nodes" else key == fleet.name)
            })
        return result

    @staticmethod
    def commit_fleet_state(
        state: dict[str, Any], fleet: Fleet, candidate: dict[str, Any]
    ) -> None:
        for bucket, entries in candidate.items():
            target = state.setdefault(bucket, {})
            for key in list(target):
                if (key.startswith(f"{fleet.name}/") if bucket == "nodes" else key == fleet.name):
                    del target[key]
            target.update(entries)

    def deliver_batch(self, state: dict[str, Any], fleet: Fleet) -> None:
        """Send at most one payload per fleet per poll; commit after all chunks succeed."""
        deliver_pending(
            state,
            "pending_delivery",
            fleet.name,
            post=lambda text: post_slack(text, self.args),
            commit=lambda candidate: self.commit_fleet_state(state, fleet, candidate),
            checkpoint=self.checkpoint,
        )

    def observe_fleet(
        self, state: dict[str, Any], fleet: Fleet, now: float, suppressed: bool
    ) -> None:
        try:
            snapshot = fetch_json(fleet.url, self.args.request_timeout)
            node_rows = validated_fleet_rows(snapshot)
            last_poll = snapshot_last_poll(snapshot)
        except Exception as error:
            self.observe_difficulty(state, fleet, None, now)
            self.handle_fleet_error(state, fleet, error, now, suppressed)
            return

        self.observe_difficulty(state, fleet, snapshot, now)

        if (
            last_poll is not None
            and now - last_poll >= self.args.dashboard_down_after
        ):
            age = now - last_poll
            error = ValueError(
                "dashboard snapshot is stale: last poll was "
                f"{format_duration(age)} ago"
            )
            self.handle_fleet_error(
                state,
                fleet,
                error,
                now,
                suppressed,
                bad_since=last_poll,
            )
            return

        if not self.handle_fleet_recovered(state, fleet, now):
            return
        if os.environ.get("ZAKURA_MAC_CRANELIFT_ALERTS_MUTED") == "1":
            node_rows = [row for row in node_rows if row.get("name") != MAC_NODE_NAME]
        self.handle_mac_fork(state, fleet, node_rows, now, suppressed)
        grace_since = max(
            self.started_at, self.fetch_recovered_at.get(fleet.name, 0)
        )
        observations = classify_node_observations(
            node_rows, now, grace_since, self.args
        )
        common_stall = shared_stall_candidate(node_rows, now)
        propagation_nodes = self.propagation_grace(state, fleet, node_rows, now)
        record_decision(state, fleet, node_rows, common_stall, propagation_nodes, now)
        if not self.reconcile_obsolete_node_alerts(
            state, fleet, observations
        ):
            return
        if not self.reconcile_duplicate_owners(
            state, fleet, observations, common_stall
        ):
            return
        reconciled, shared_nodes = self.reconcile_shared_stall(
            state,
            fleet,
            node_rows,
            observations,
            common_stall,
            now,
            suppressed,
        )
        if not reconciled:
            return

        for observation in observations:
            self.handle_node_observation(
                state,
                fleet,
                observation,
                now,
                suppressed,
                observation.condition == "stalled"
                and observation.name in (shared_nodes | propagation_nodes),
            )

    def observe_difficulty(self, state, fleet, snapshot, now):
        """Share this fleet's persisted incident and durable Slack delivery."""
        if not fleet.difficulty_monitor:
            return
        entry = state.setdefault("difficulty", {}).setdefault(fleet.name, {})
        for message in difficulty.update(entry, snapshot, now):
            self.notify(message + f"\ndashboard: {slack_dashboard_url(fleet.dashboard_url)}", self.args)

    def handle_mac_fork(self, state, fleet, rows, now, suppressed):
        """Alert on proven >10-block divergence against 70% of all other nodes.

        Missing or racing samples cannot prove a fork or clear an existing one.
        Offline peers remain in the denominator, preventing a reduced quorum.
        """
        if os.environ.get("ZAKURA_MAC_CRANELIFT_ALERTS_MUTED") == "1":
            return
        if fleet.name != "mainnet":
            return
        previous = state.get("mac_forks", {}).get(fleet.name, {})
        mac = next((row for row in rows if row.get("name") == MAC_NODE_NAME), None)
        if mac is None or not tip_is_verifiable(mac):
            mac_recovery_ready(previous, now, False)
            return
        tip = coerce_height(mac.get("height"))
        if tip is None or tip < 10:
            mac_recovery_ready(previous, now, False)
            return
        height = tip - 10
        block_hash = ancestor_at(mac, height)
        if not block_hash:
            mac_recovery_ready(previous, now, False)
            return
        others = [row for row in rows if row.get("name") != MAC_NODE_NAME]
        if not others:
            mac_recovery_ready(previous, now, False)
            return
        groups = {}
        for row in others:
            if not tip_is_verifiable(row):
                continue
            value = ancestor_at(row, height)
            if value:
                groups[value] = groups.get(value, 0) + 1
        quorum = (7 * len(others) + 9) // 10
        agreed = next((value for value, count in groups.items() if count >= quorum), None)
        if agreed is None:
            previous = state.get("mac_forks", {}).get(fleet.name, {})
            mac_recovery_ready(previous, now, False)
            return
        bucket = state.setdefault("mac_forks", {})
        previous = bucket.get(fleet.name, {})
        if previous.get("alerting") and agreed == block_hash:
            if not mac_recovery_ready(previous, now, True):
                return
        elif previous:
            mac_recovery_ready(previous, now, False)
        update_alert_state(
            bucket, fleet.name, "fork" if agreed != block_hash else "ok", now, 0,
            f":rotating_light: *Zakura mainnet* - `{MAC_NODE_NAME}` forked for more than 10 blocks\n"
            f"{groups[agreed]}/{len(others)} other nodes agree at height {height}\n"
            "dashboard: https://status.mainnet.zakura.valargroup.dev/",
            f":white_check_mark: *Zakura mainnet* - `{MAC_NODE_NAME}` fork recovered\n"
            "dashboard: https://status.mainnet.zakura.valargroup.dev/",
            now, suppressed, self.args, tip, notify=self.notify,
        )

    def propagation_grace(
        self, state: dict[str, Any], fleet: Fleet, rows: list[dict[str, Any]], now: float
    ) -> set[str]:
        """Briefly protect unchanged former tip followers during proven tip extension.

        Each timer stays anchored to the first observed extension, even across
        polls, further blocks, and restarts. Existing alerts are never suppressed.
        Missing height/hash/timer or conflicting ancestry cancels the grace.
        An unsampled ancestry depth alone does not cancel a previously proven
        reference; it can only use the remainder of the original deadline.
        """
        bucket = state.setdefault("propagation", {})
        pending = bucket.setdefault(fleet.name, {})
        observable = [row for row in rows if tip_is_observable(row)]
        hashes: dict[int, set[str]] = {}
        for row in observable:
            if not tip_is_verifiable(row):
                pending.clear()
                return set()
            hashes.setdefault(coerce_height(row["height"]), set()).add(
                validated_block_hash(row["block_hash"])
            )
        if any(len(values) != 1 for values in hashes.values()):
            pending.clear()
            return set()

        previous = state.get("shared_stalls", {}).get(fleet.name, {})
        height, block_hash = self.shared_event_identity(previous)
        last_seen = coerce_float(previous.get("last_seen"))
        recent_shared = (
            previous.get("condition") == "stalled"
            and previous.get("owner") == "shared"
            and last_seen is not None
            and 0 <= now - last_seen <= PROPAGATION_GRACE_SECONDS
            and height is not None and bool(block_hash)
        )

        def extension_references(
            anchor_height: int, anchor_hash: str, known: dict[str, Any]
        ) -> dict[str, Any] | None:
            higher_rows = [
                row for row in observable
                if coerce_height(row["height"]) > anchor_height
            ]
            if not higher_rows:
                return None
            confirmed = {}
            for row in higher_rows:
                name = row["name"]
                direct = ancestor_at(row, anchor_height)
                if direct is not None and direct != anchor_hash:
                    return None
                reference = known.get(name)
                linked = False
                if reference:
                    if coerce_height(row["height"]) < reference["height"]:
                        return None
                    ancestor = ancestor_at(row, reference["height"])
                    if ancestor is not None and ancestor != reference["hash"]:
                        return None
                    linked = ancestor == reference["hash"]
                if direct == anchor_hash or linked:
                    confirmed[name] = {
                        "height": coerce_height(row["height"]),
                        "hash": validated_block_hash(row["block_hash"]),
                    }
                elif reference:
                    # Missing a sampled depth does not revoke an established,
                    # bounded grace. Retain only the last positively linked tip;
                    # an unproven newer tip must not become an ancestry witness.
                    confirmed[name] = reference
                else:
                    return None
            return confirmed

        references = extension_references(height, block_hash, {}) if recent_shared else None
        for name in list(pending):
            entry = pending[name]
            updated = extension_references(
                entry["height"], entry["hash"], entry.get("references", {})
            )
            if updated is None:
                del pending[name]
            else:
                entry["references"] = updated

        current = {str(row["name"]): row for row in observable}
        for name in list(pending):
            entry = pending[name]
            row = current.get(name)
            if (
                row is None
                or coerce_height(row["height"]) != entry["height"]
                or validated_block_hash(row["block_hash"]) != entry["hash"]
            ):
                del pending[name]
        if references is not None:
            for name in previous.get("node_names", []):
                row = current.get(name)
                old_alert = state.get("nodes", {}).get(node_state_key(fleet.name, name), {})
                if (
                    row and not old_alert.get("alerting")
                    and coerce_height(row["height"]) == height
                    and validated_block_hash(row["block_hash"]) == block_hash
                ):
                    pending.setdefault(
                        name, {
                            "height": height, "hash": block_hash, "since": now,
                            "references": references,
                        }
                    )
        return {
            name for name, entry in pending.items()
            if 0 <= now - entry["since"] < PROPAGATION_GRACE_SECONDS
        }

    def handle_release_state(
        self,
        state: dict[str, Any],
        target: ReleaseState,
        now: float,
        suppressed: bool,
    ) -> None:
        bucket = state.setdefault("release_state", {})
        key = target.name
        entry = bucket.get(key, {})
        height: Any = entry.get("height")
        threshold = 0.0

        try:
            pointer = fetch_json(target.url, self.args.request_timeout)
            meta_url = pointer.get("meta_url")
            if not isinstance(meta_url, str):
                raise ValueError(f"pointer has no meta_url: {target.url}")
            meta = fetch_json(meta_url, self.args.request_timeout)
            height = pointer.get("height", height)
            condition, detail = release_state_condition(target, pointer, meta, now)
        except Exception as error:
            condition, detail = "unreachable", str(error)
            # Every fetch failure waits out the same grace. The edge returns a new kind
            # of one-poll blip every few weeks (5xx, 429, resets, timeouts), and the
            # bundle only goes stale after 48 hours, so an hour's delay loses nothing.
            # A failed fetch also cannot clear the last notified incident. Keep it
            # until a readable bundle can establish its next condition.
            if entry.get("alerting"):
                entry["last_seen"] = now
                return
            threshold = RELEASE_STATE_FETCH_GRACE_SECONDS

        previous_bad_since = coerce_float(entry.get("bad_since"))
        bad_since = (
            previous_bad_since
            if entry.get("condition") == condition
            and condition != "ok"
            and previous_bad_since is not None
            else now
        )

        # Only fetch failures get a grace period. A readable bundle that is invalid,
        # incomplete, or stale still requires immediate attention.
        update_alert_state(
            bucket,
            key,
            condition,
            bad_since,
            threshold,
            release_state_alert_text(target, condition, detail, height),
            release_state_recovery_text(target, entry),
            now,
            suppressed,
            self.args,
            notify=self.notify,
        )
        bucket.setdefault(key, {})["height"] = height

    def handle_fleet_error(
        self,
        state: dict[str, Any],
        fleet: Fleet,
        error: Exception,
        now: float,
        suppressed: bool,
        bad_since: float | None = None,
    ) -> None:
        key = fleet.name
        if fleet.name == "mainnet":
            mac_recovery_ready(state.get("nodes", {}).get(node_state_key("mainnet", MAC_NODE_NAME), {}), now, False)
            mac_recovery_ready(state.get("mac_forks", {}).get("mainnet", {}), now, False)
        bucket = state.setdefault("fleets", {})
        entry = bucket.get(key, {})
        previous_bad_since = coerce_float(entry.get("bad_since"))
        detected_bad_since = now if bad_since is None else min(now, bad_since)
        if entry.get("condition") == "unreachable" and previous_bad_since is not None:
            bad_since = min(previous_bad_since, detected_bad_since)
        else:
            bad_since = detected_bad_since
        age = now - bad_since
        update_alert_state(
            bucket,
            key,
            "unreachable",
            bad_since,
            self.args.dashboard_down_after,
            fleet_alert_text(fleet, error, age),
            fleet_recovery_text(fleet, entry),
            now,
            suppressed,
            self.args,
            notify=self.notify,
        )

    def handle_fleet_recovered(
        self,
        state: dict[str, Any],
        fleet: Fleet,
        now: float,
    ) -> bool:
        key = fleet.name
        bucket = state.setdefault("fleets", {})
        previous = dict(bucket.get(key, {}))
        if previous.get("condition") == "unreachable":
            self.fetch_recovered_at[fleet.name] = now

        update_alert_state(
            bucket,
            key,
            "ok",
            now,
            0,
            "",
            fleet_recovery_text(fleet, previous),
            now,
            False,
            self.args,
            notify=self.notify,
        )
        return not (
            previous.get("alerting")
            and bucket.get(key, {}).get("alerting")
        )

    @staticmethod
    def node_event_height(entry: dict[str, Any]) -> int | None:
        return coerce_height(entry.get("event_height", entry.get("alert_height")))

    @classmethod
    def node_alert_matches_observation(
        cls, entry: dict[str, Any], observation: NodeObservation
    ) -> bool:
        previous_condition = entry.get("condition")
        if previous_condition == observation.condition:
            if observation.condition != "stalled":
                return True
            previous_height = cls.node_event_height(entry)
            return (
                previous_height is None
                or observation.height is None
                or previous_height == observation.height
            )

        if previous_condition == "stalled" and observation.condition == "ok":
            return not stall_cleared(entry, observation.height)
        return False

    def reconcile_obsolete_node_alerts(
        self,
        state: dict[str, Any],
        fleet: Fleet,
        observations: tuple[NodeObservation, ...],
    ) -> bool:
        bucket = state.setdefault("nodes", {})
        for observation in observations:
            if observation.name == MAC_NODE_NAME:
                continue
            key = node_state_key(fleet.name, observation.name)
            previous = dict(bucket.get(key, {}))
            if not previous.get("alerting"):
                continue
            if self.node_alert_matches_observation(previous, observation):
                continue
            if not self.notify(
                node_recovery_text(fleet, observation.row, previous), self.args
            ):
                return False
            bucket[key] = {"condition": "ok", "alerting": False}
        return True

    @staticmethod
    def shared_event_identity(entry: dict[str, Any]) -> tuple[int | None, str]:
        height = coerce_height(entry.get("event_height", entry.get("alert_height")))
        return height, normalized_block_hash(entry.get("event_hash"))

    @classmethod
    def shared_event_matches_tip(
        cls, entry: dict[str, Any], common_stall: SharedTip
    ) -> bool:
        height, block_hash = cls.shared_event_identity(entry)
        return (
            entry.get("condition") == "stalled"
            and height == common_stall.height
            and (not block_hash or block_hash == common_stall.block_hash)
        )

    @staticmethod
    def observation_matches_shared_event(
        observation: NodeObservation,
        height: int | None,
        block_hash: str,
    ) -> bool:
        return (
            observation.condition == "stalled"
            and height is not None
            and observation.height == height
            and (not block_hash or observation.block_hash == block_hash)
        )

    @classmethod
    def active_node_owners(
        cls,
        state: dict[str, Any],
        fleet: Fleet,
        observations: tuple[NodeObservation, ...],
        height: int | None,
        block_hash: str,
    ) -> list[NodeObservation]:
        bucket = state.setdefault("nodes", {})
        owners = []
        for observation in observations:
            entry = bucket.get(node_state_key(fleet.name, observation.name), {})
            alert_height = cls.node_event_height(entry)
            if (
                entry.get("condition") == "stalled"
                and entry.get("alerting")
                and (alert_height is None or alert_height == height)
                and observation.height == height
                and (not block_hash or observation.block_hash == block_hash)
                and cls.node_alert_matches_observation(
                    entry, observation
                )
            ):
                owners.append(observation)
        return sorted(owners, key=lambda observation: observation.name)

    def reconcile_duplicate_owners(
        self,
        state: dict[str, Any],
        fleet: Fleet,
        observations: tuple[NodeObservation, ...],
        common_stall: SharedTip | None,
    ) -> bool:
        shared_bucket = state.setdefault("shared_stalls", {})
        shared_entry = dict(shared_bucket.get(fleet.name, {}))
        shared_height, shared_hash = self.shared_event_identity(shared_entry)

        if shared_entry.get("alerting"):
            node_owners = self.active_node_owners(
                state,
                fleet,
                observations,
                shared_height,
                shared_hash,
            )
            if node_owners:
                if not self.notify(
                    shared_stall_recovery_text(
                        fleet,
                        shared_height,
                        "constituent node alert continues to represent this incident",
                    ),
                    self.args,
                ):
                    return False
                shared_bucket[fleet.name] = {
                    "condition": "ok",
                    "alerting": False,
                }

        if common_stall is None:
            return True

        node_owners = self.active_node_owners(
            state,
            fleet,
            observations,
            common_stall.height,
            common_stall.block_hash,
        )
        if len(node_owners) < 2:
            return True

        owner = node_owners[0]
        bucket = state.setdefault("nodes", {})
        for duplicate in node_owners[1:]:
            text = duplicate_stall_recovery_text(
                fleet,
                duplicate.name,
                owner.name,
                common_stall.height,
            )
            if not self.notify(text, self.args):
                return False
            bucket[node_state_key(fleet.name, duplicate.name)] = {
                "condition": "ok",
                "alerting": False,
            }
        return True

    def reconcile_shared_stall(
        self,
        state: dict[str, Any],
        fleet: Fleet,
        rows: list[dict[str, Any]],
        observations: tuple[NodeObservation, ...],
        common_stall: SharedTip | None,
        now: float,
        suppressed: bool,
    ) -> tuple[bool, set[str]]:
        bucket = state.setdefault("shared_stalls", {})
        previous = dict(bucket.get(fleet.name, {}))
        heights = [
            height
            for row in rows
            if tip_is_verifiable(row)
            if (height := coerce_height(row.get("height"))) is not None
        ]
        current_height = max(heights, default=None)

        if common_stall is None:
            return self.clear_or_hold_shared_stall(
                bucket,
                fleet,
                observations,
                previous,
                current_height,
            )

        previous_height, _previous_hash = self.shared_event_identity(previous)
        same_event = self.shared_event_matches_tip(previous, common_stall)

        if not same_event:
            recovery_detail = (
                "network height advanced"
                if previous_height is not None
                and common_stall.height > previous_height
                else "shared tip changed"
            )
            if previous.get("alerting") and not self.notify(
                shared_stall_recovery_text(
                    fleet, common_stall.height, recovery_detail
                ),
                self.args,
            ):
                return False, set()
            previous = {}

        bad_since = common_stall.bad_since
        timer_floor = bad_since
        if same_event:
            previous_bad_since = coerce_float(previous.get("bad_since"))
            if previous_bad_since is None:
                previous_bad_since = bad_since
            previous_nodes = set(previous.get("node_names") or ())
            current_nodes = set(common_stall.node_names)
            if previous_nodes == current_nodes:
                timer_floor = coerce_float(previous.get("timer_floor"))
                if timer_floor is None:
                    timer_floor = previous_bad_since
                bad_since = max(
                    timer_floor,
                    min(previous_bad_since, bad_since),
                )
            else:
                # A changed constituent set starts a conservative timer boundary.
                # Persist the boundary so the next poll cannot backdate it.
                bad_since = max(previous_bad_since, bad_since)
                timer_floor = bad_since
        age = now - bad_since
        alerting = bool(previous.get("alerting"))
        node_owners = self.active_node_owners(
            state,
            fleet,
            observations,
            common_stall.height,
            common_stall.block_hash,
        )
        node_owner = node_owners[0].name if node_owners else None
        next_entry = {
            "condition": "stalled",
            "event_height": common_stall.height,
            "event_hash": common_stall.block_hash,
            "node_names": list(common_stall.node_names),
            "bad_since": bad_since,
            "timer_floor": timer_floor,
            "alerting": alerting,
            "owner": f"node:{node_owner}" if node_owner else "shared",
            "last_seen": now,
        }
        if alerting:
            next_entry["alert_height"] = common_stall.height
            if "last_alert_at" in previous:
                next_entry["last_alert_at"] = previous["last_alert_at"]

        if not alerting and node_owner is None and age >= self.args.shared_stalled_after:
            if suppressed:
                if not previous.get("suppression_logged"):
                    print(
                        f"suppressed alert for {fleet.name}: shared stall for "
                        f"{format_duration(age)}"
                    )
                next_entry["suppression_logged"] = True
            else:
                participant_names = set(common_stall.node_names)
                participant_rows = [
                    row
                    for row in rows
                    if str(row.get("name") or "unknown") in participant_names
                ]
                alert_text = shared_stall_alert_text(
                    fleet,
                    common_stall.height,
                    common_stall.block_hash,
                    len(common_stall.node_names),
                    age,
                    participant_rows,
                )
                if self.notify(alert_text, self.args):
                    next_entry["alerting"] = True
                    next_entry["last_alert_at"] = now
                    next_entry["alert_height"] = common_stall.height

        bucket[fleet.name] = next_entry
        return True, set(common_stall.node_names)

    def clear_or_hold_shared_stall(
        self,
        bucket: dict[str, Any],
        fleet: Fleet,
        observations: tuple[NodeObservation, ...],
        previous: dict[str, Any],
        current_height: int | None,
    ) -> tuple[bool, set[str]]:
        if not previous.get("alerting"):
            bucket[fleet.name] = {"condition": "ok", "alerting": False}
            return True, set()

        previous_height = coerce_height(
            previous.get("event_height", previous.get("alert_height"))
        )
        eligible_count = sum(
            tip_is_verifiable(observation.row) for observation in observations
        )
        if current_height is not None and (
            previous_height is None or current_height > previous_height
        ):
            detail = "network height advanced"
        elif eligible_count >= 2:
            detail = "nodes no longer share one verifiable tip"
        else:
            previous["owner"] = "shared"
            bucket[fleet.name] = previous
            previous_hash = normalized_block_hash(previous.get("event_hash"))
            owned_nodes = {
                observation.name
                for observation in observations
                if self.observation_matches_shared_event(
                    observation, previous_height, previous_hash
                )
            }
            return True, owned_nodes

        if not self.notify(
            shared_stall_recovery_text(fleet, current_height, detail), self.args
        ):
            return False, set()
        bucket[fleet.name] = {"condition": "ok", "alerting": False}
        return True, set()

    def handle_node_observation(
        self,
        state: dict[str, Any],
        fleet: Fleet,
        observation: NodeObservation,
        now: float,
        suppressed: bool,
        coalesced: bool = False,
    ) -> None:
        if observation.name == MAC_NODE_NAME and os.environ.get("ZAKURA_MAC_CRANELIFT_ALERTS_MUTED") == "1":
            return
        key = node_state_key(fleet.name, observation.name)
        bucket = state.setdefault("nodes", {})
        previous = dict(bucket.get(key, {}))
        if observation.name == MAC_NODE_NAME and previous.get("alerting"):
            good = observation.condition == "ok" and tip_is_verifiable(observation.row)
            ready = mac_recovery_ready(previous, now, good)
            bucket[key] = previous
            if observation.condition == "ok" and not ready:
                return
        previous_height = self.node_event_height(previous)
        same_stall_event = (
            observation.condition == "stalled"
            and previous.get("condition") == "stalled"
            and (
                previous_height is None
                or observation.height is None
                or previous_height == observation.height
            )
        )
        if (
            observation.condition == "stalled"
            and previous.get("condition") == "stalled"
            and not same_stall_event
        ):
            previous = {}
            bucket[key] = {"condition": "ok", "alerting": False}

        bad_since = observation.bad_since
        if (
            observation.condition != "ok"
            and previous.get("condition") == observation.condition
        ):
            previous_bad_since = coerce_float(previous.get("bad_since"))
            if previous_bad_since is not None:
                bad_since = min(previous_bad_since, bad_since)
        age = now - bad_since

        update_alert_state(
            bucket,
            key,
            observation.condition,
            bad_since,
            observation.threshold,
            node_alert_text(fleet, observation.row, observation.condition, age),
            node_recovery_text(fleet, observation.row, previous),
            now,
            suppressed or coalesced,
            self.args,
            observation.height,
            log_suppressed=not coalesced,
            notify=self.notify,
        )
        if observation.condition == "stalled":
            entry = bucket.get(key, {})
            if entry.get("condition") == "stalled" and observation.height is not None:
                entry["event_height"] = observation.height


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Alert Slack when Zakura fleet dashboard nodes stay unhealthy."
    )
    parser.add_argument("--config", required=True, type=Path, help="fleet TOML config")
    parser.add_argument(
        "--state-file",
        type=Path,
        default=Path("/var/lib/zakura-fleet-watchdog/state.json"),
        help="JSON file used to persist alert state",
    )
    parser.add_argument("--interval", type=float, default=60.0, help="poll interval seconds")
    parser.add_argument(
        "--down-after",
        type=float,
        default=600.0,
        help="alert after down/rpc_error has persisted this many seconds",
    )
    parser.add_argument(
        "--stalled-after",
        type=float,
        default=600.0,
        help="alert after no block progress for this many seconds",
    )
    parser.add_argument(
        "--shared-stalled-after",
        type=float,
        default=1800.0,
        help="alert after a strict majority shares the highest observable tip this long",
    )
    parser.add_argument(
        "--dashboard-down-after",
        type=float,
        default=600.0,
        help="alert after a dashboard fetch failure persists this many seconds",
    )
    parser.add_argument(
        "--starting-grace",
        type=float,
        default=120.0,
        help="ignore starting nodes for this many seconds after startup or fetch recovery",
    )
    parser.add_argument(
        "--suppression-file",
        type=Path,
        default=Path("/run/zakura-fleet-watchdog/deploy-suppressed-until"),
        help="Unix timestamp file that suppresses failure alerts while in the future",
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=20.0,
        help="dashboard request timeout seconds",
    )
    parser.add_argument(
        "--slack-timeout",
        type=float,
        default=20.0,
        help="Slack webhook request timeout seconds",
    )
    parser.add_argument("--mac-comparison", type=Path,
                        default=(Path("/opt/zakura-mac-verifier/comparison.py")
                                 if os.environ.get("ZAKURA_MAC_CRANELIFT_COMPARISON") == "1" else None))
    parser.add_argument("--mac-comparison-state", type=Path,
                        default=Path("/var/lib/zakura-mac-verifier"))
    parser.add_argument("--mac-comparison-receipt", type=Path,
                        default=Path("/etc/zakura-mac-verifier/receipt.json"))
    parser.add_argument("--mac-comparison-identity", type=Path,
                        default=Path("/etc/zakura-mac-verifier/dashboard.json"))
    parser.add_argument("--mac-comparison-public-status", type=Path,
                        default=Path("/var/lib/zakura-mac-cranelift-public/status.json"))
    parser.add_argument("--mac-comparison-alerts", action="store_true",
                        default=os.environ.get("ZAKURA_MAC_CRANELIFT_COMPARISON_ALERTS") == "1")
    parser.add_argument(
        "--compat-monitoring",
        action="store_true",
        default=os.environ.get(monitor.ENABLE_ENV) == "1",
        help="probe the [[compatibility]] target over SSH (cutover sets "
        f"{monitor.ENABLE_ENV}=1 through a systemd drop-in)",
    )
    parser.add_argument("--once", action="store_true", help="poll once, update state, and exit")
    parser.add_argument("--dry-run", action="store_true", help="log Slack messages instead")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    fleets = load_fleets(args.config)
    compatibility = [
        monitor.ProbeWorker(target)
        for target in monitor.load_compatibility_targets(args.config)
    ] if args.compat_monitoring else []
    watchdog = Watchdog(
        fleets, args, load_release_state(args.config),
        checkpoint=lambda state: save_state(args.state_file, state),
        compatibility=compatibility,
        nu7_dashboard=nu7.load_targets(args.config),
    )

    while True:
        state = load_state(args.state_file)
        if args.once:
            # A one-shot run waits for its probe so the result is observable.
            for worker in compatibility:
                worker.wait(
                    worker.target.timeout + monitor.OVERRUN_GRACE_SECONDS, keep=True
                )
        watchdog.run_once(state)
        save_state(args.state_file, state)

        if args.once:
            return 0

        time.sleep(args.interval)


if __name__ == "__main__":
    raise SystemExit(main())
