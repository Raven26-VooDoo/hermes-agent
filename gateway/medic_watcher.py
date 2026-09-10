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
    """Pure read: every currently-open, actively-leased top-level session's staleness, worst-first.

    ``session_db`` is any object exposing a DB-API-ish ``execute`` (a real ``SessionDB``'s
    underlying connection, or a plain ``sqlite3.Connection`` in tests) against the standard
    ``sessions``/``session_turn_leases`` schema. A session with ``last_activity_at IS NULL``
    (started but never touched yet -- e.g. the very first moment of a brand-new session) is
    reported not-stale: it hasn't had a chance to prove liveness one way or the other, and a false
    911 on session start is exactly the failure mode Decision 2 exists to prevent.

    Only sessions holding a row (any row, expired or not) in ``session_turn_leases`` (the same
    durable, cross-process lease ``agent.turn_facade_lease.DurableTurnLease`` acquires at turn
    entry) are even considered here. Found live: ``sessions.last_activity_at`` only ever updates
    DURING an active turn (``agent.activity_tracking._touch_activity`` is called exclusively from
    turn/tool/API-call code paths, confirmed by reading every real call site) -- it freezes the
    moment a turn concludes and simply holds that value while a session sits correctly idle
    waiting for the next human message, for however long that takes. Without this lease gate,
    EVERY session would eventually look "stale" the instant nobody happens to be actively chatting
    with it, which is not a 911, it's a chat session between messages. A session with no lease row
    at all is reported not-stale here unconditionally, the same as "never touched yet": the row is
    only ever deleted on a CLEAN turn exit (``agent/turn_facade.py``'s own ``finally: lease.release()``),
    so no row means the last turn actually finished, not that something is silently wrong.

    Deliberately NOT filtered on ``expires_at > now`` (an earlier version of this fix was): a
    process that crashes mid-turn leaves its lease row behind, EXPIRED, forever -- per
    ``DurableTurnLease.stop_refresher``'s own docstring, that's the system's own signal for
    "stale-turn cleanup should reclaim this," not evidence nothing is wrong. Filtering those rows
    out made a crashed process permanently INVISIBLE to this check -- the single worst case,
    found by independent review. A lease row's mere presence (whether still valid or expired) means
    a turn was or is in flight; that's the only thing this gate needs to know. The 300s staleness
    threshold itself, not lease expiry, is what actually judges whether that turn is still healthy.
    """
    now = time.time() if now is None else now
    rows = session_db.execute(
        """
        SELECT s.id, s.last_activity_at FROM sessions s
        JOIN session_turn_leases l ON l.conversation_id = s.id
        WHERE s.parent_session_id IS NULL AND s.ended_at IS NULL
        """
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


# The actual, primary target this module exists for (found 2026-09-09, VooDoo direct): not a
# technical turn-stall (agent.turn_liveness.TurnLivenessWatchdog already handles that, faster and
# more precisely, and is a separate signal MEDIC should hook rather than re-derive) -- a
# *delegated mission going silent for hours* while the underlying process may still be technically
# alive. Distinct from both the top-level heartbeat above and the supervision layer's kanban
# worker/observer PID-death detection: this checks whether anyone has actually REPORTED anything
# on an active task, not whether a process is running. Real, already-existing kanban columns:
# task_comments.created_at (a human-readable status update) and tasks.status.
DEFAULT_MISSION_SILENCE_SECONDS = 30 * 60  # provisional; tune against real dispatch cadence data

# Statuses where silence is meaningful: 'running' is active execution; 'blocked' is exactly the
# "something went wrong" state VooDoo's complaint describes -- a blocked task with no comment
# explaining why, sitting for hours, is the failure mode itself, not merely adjacent to it.
_SILENCE_WATCHED_STATUSES = ("running", "blocked")


@dataclass(frozen=True)
class MissionSilencePulse:
    task_id: str
    assignee: str | None
    status: str
    last_reported_at: float | None
    seconds_since_report: float | None
    silent: bool


def check_mission_silence(
    conn: Any, *, now: float | None = None, silence_after_seconds: float = DEFAULT_MISSION_SILENCE_SECONDS,
) -> list[MissionSilencePulse]:
    """Pure read: every active/blocked kanban task's reporting silence, worst-first.

    ``last_reported_at`` is the most recent of the task's own ``started_at`` and its newest
    ``task_comments.created_at`` -- a task that started 2 hours ago but got a comment 5 minutes ago
    is NOT silent; a task with zero comments ever is judged from its own start time, not treated as
    perpetually silent or perpetually fresh. ``conn`` is any DB-API-ish connection exposing
    ``execute`` (a real kanban ``sqlite3.Connection``, or an equivalent test double) against the
    standard kanban schema (``tasks``, ``task_comments``).
    """
    now = time.time() if now is None else now
    placeholders = ",".join("?" for _ in _SILENCE_WATCHED_STATUSES)
    rows = conn.execute(
        f"""
        SELECT t.id, t.assignee, t.status, t.started_at,
               (SELECT MAX(c.created_at) FROM task_comments c WHERE c.task_id = t.id) AS last_comment_at
        FROM tasks t
        WHERE t.status IN ({placeholders})
        """,
        _SILENCE_WATCHED_STATUSES,
    ).fetchall()

    def _safe_float(value: Any) -> float | None:
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    pulses: list[MissionSilencePulse] = []
    for row in rows:
        task_id, assignee, status, started_at, last_comment_at = row[0], row[1], row[2], row[3], row[4]
        # Converted independently, not as one list comprehension over both columns -- a
        # comprehension aborts entirely on the FIRST bad value, discarding a perfectly good one
        # right alongside it (found by independent review: a corrupt started_at silently threw
        # away a real, valid task_comments timestamp, hiding genuine hours-long silence -- the
        # exact failure this function exists to catch).
        candidates = [v for v in (_safe_float(started_at), _safe_float(last_comment_at)) if v is not None]
        if not candidates:
            pulses.append(MissionSilencePulse(task_id, assignee, status, None, None, silent=False))
            continue
        last_reported_at = max(candidates)
        seconds_since = now - last_reported_at
        pulses.append(MissionSilencePulse(
            task_id, assignee, status, last_reported_at, seconds_since,
            silent=seconds_since >= silence_after_seconds,
        ))
    pulses.sort(key=lambda p: (p.seconds_since_report is None, -(p.seconds_since_report or 0)))
    return pulses
