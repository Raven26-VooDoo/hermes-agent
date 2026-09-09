"""MEDIC's cheap, deterministic, non-LLM watcher (ECO-2026-000074 rebuild, 2026-09-09).

Lives inside the gateway's existing housekeeping loop once wired (Milestone 2) — not new
infrastructure, not sandboxed, natural host-level read access, same failure isolation as every
other housekeeping chore. This module is added incrementally: Milestone 1 ships the pure,
independently-testable top-level heartbeat check only; it is not yet registered as a housekeeping
chore and not yet wired to the incident ledger or any notification path.

Heartbeat check needs no new writer. ``agent.activity_tracking.AIAgent._touch_activity`` already
persists ``sessions.last_activity_at`` (via ``SessionDB.touch_session_activity``, rate-limited to
at most once per ``SESSION_ACTIVITY_HEARTBEAT_MIN_INTERVAL_SECONDS`` = 60s) for *every* active
turn, top-level sessions included -- this is a pure read against that existing column, scoped to
the root install's own sessions (``parent_session_id IS NULL``, i.e. not a delegated child, which
already has its own stale-child detection via ``tools/delegate_tool_child_run.py``).
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

# No time limit is ever placed on legitimately heartbeating work (locked design, Decision 2) --
# this is purely "how long since the last confirmed sign of life," tuned against real production
# data per the design's own note that the exact threshold is a tuning parameter, not a fixed
# constant. 5 minutes is deliberately generous relative to the 60s write cadence: a genuinely
# healthy session, including one mid-way through a slow model call (which itself refreshes
# last_activity_ts per tools/delegate_tool_child_run.py's own heartbeat comment), should never
# come close to this gap.
DEFAULT_TOP_LEVEL_STALE_SECONDS = 300.0


@dataclass(frozen=True)
class TopLevelSessionPulse:
    session_id: str
    last_activity_at: float | None
    seconds_since_activity: float | None
    stale: bool


def check_top_level_heartbeats(
    session_db: Any, *, now: float | None = None, stale_after_seconds: float = DEFAULT_TOP_LEVEL_STALE_SECONDS,
) -> list[TopLevelSessionPulse]:
    """Pure read: every currently-open top-level session's staleness, worst-first.

    ``session_db`` is any object exposing a DB-API-ish ``execute`` (a real ``SessionDB``'s
    underlying connection, or a plain ``sqlite3.Connection`` in tests) against the standard
    ``sessions`` schema. A session with ``last_activity_at IS NULL`` (started but never touched
    yet -- e.g. the very first moment of a brand-new session) is reported not-stale: it hasn't had
    a chance to prove liveness one way or the other, and a false 911 on session start is exactly
    the failure mode Decision 2 exists to prevent.
    """
    now = time.time() if now is None else now
    rows = session_db.execute(
        "SELECT id, last_activity_at FROM sessions WHERE parent_session_id IS NULL AND ended_at IS NULL"
    ).fetchall()
    pulses: list[TopLevelSessionPulse] = []
    for row in rows:
        session_id, last_activity_at = row[0], row[1]
        if last_activity_at is None:
            pulses.append(TopLevelSessionPulse(session_id, None, None, stale=False))
            continue
        try:
            seconds_since = now - float(last_activity_at)
        except (TypeError, ValueError):
            # A malformed value (SQLite's dynamic typing permits garbage in a REAL column) must
            # not poison every OTHER session's pulse in this sweep (found by independent review --
            # the original version had no per-row isolation at all). It also isn't reported stale:
            # a corrupt value is a data-integrity anomaly, not evidence of heartbeat loss, and
            # false-triggering a 911 for the wrong reason is exactly the failure mode Decision 2
            # exists to prevent. Same conservative "can't prove liveness either way" treatment as
            # a session that hasn't been touched yet.
            pulses.append(TopLevelSessionPulse(session_id, None, None, stale=False))
            continue
        pulses.append(TopLevelSessionPulse(
            session_id, float(last_activity_at), seconds_since,
            stale=seconds_since >= stale_after_seconds,
        ))
    pulses.sort(key=lambda p: (p.seconds_since_activity is None, -(p.seconds_since_activity or 0)))
    return pulses
