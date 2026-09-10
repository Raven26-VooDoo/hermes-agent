"""MEDIC's mission_silence resolution lifecycle (ECO-2026-000074, 2026-09-10).

A real, stated gap ORACLE's own independent operational review found (t_705d2709, comment 953):
"no incident is ever durably marked resolved in production" — ``IncidentLedger.resolve_with_recovery``
has existed and been tested since Milestone 2, but nothing in the live housekeeping tick ever calls
it. Every mission_silence incident this build has ever opened stays ``state == 'detected'`` in the
ledger forever, even long after the underlying task genuinely recovered. Confirmed directly: the
ONE ``resolved`` entry in the real production ledger was hand-run via a bespoke one-off script
(``apply_resolution.py``, not part of this repo), not through any production code path.

This closes that gap for the one recovery evidence kind ``mission_silence`` already has a real,
locked contract for (``_RECOVERY_EVIDENCE_BY_TRIGGER["mission_silence"] = {"fresh_task_comment"}``,
``agent/medic_incidents.py``): a task that goes silent, then genuinely gets a fresh, real report
(a task_comments row from anyone other than MEDIC itself, dated after the incident was detected)
counts as real recovery evidence. Deliberately does NOT invent a new evidence kind for "task
reached a terminal status with no fresh comment" -- that would mean extending an already-reviewed,
locked lifecycle contract, a separable, larger decision not made here. Stated plainly, not
silently glossed over: a task closed/archived without ever getting a fresh comment stays open in
the ledger under this mechanism alone.

This is also the real prerequisite for any honest "time to resolution" statistic
(``agent.medic_audit_report``) -- without a real resolved_at timestamp, there is nothing to
measure a duration against.

**Real gap, stated plainly, not silently accepted:** resolution here triggers on ANY fresh
non-medic comment on the task, with no semantic understanding of its content -- the same
"timestamp+author signal only" philosophy ``check_mission_silence`` itself already uses, not
something invented for this module. A comment that says "still broken, need help" is exactly as
valid a resolution trigger here as a genuine recovery report. This is a real, two-directional
limitation (under-resolution: a task closed without ever getting a fresh comment stays open
forever under this mechanism alone; over-resolution: a non-recovery comment can close an incident
that isn't actually fixed) -- both stated here explicitly rather than only the one-directional gap
an earlier version of this docstring named.

**Found by independent adversarial review, real and fixed:** the original version of this
function had no awareness of ``agent.medic_interactivity``'s own pending-question state --
resolving an incident out from under a pending Slack Q&A (a human asked a question, a Claude
worker is still investigating) silently and permanently orphaned that answer:
``poll_incident_interactivity`` only services threads for incidents still in ``ledger.active()``,
so the moment an incident resolves, its thread is never serviced again, and the eventually-
finished worker's answer is never fetched or relayed. Fixed: an incident with a real
``IncidentThreadStore`` row whose ``pending_task_id`` is still set is deliberately skipped this
tick -- resolution is DEFERRED, never lost, until the pending question is answered and relayed
(which clears ``pending_task_id``), at which point a later tick can safely resolve it.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any, Optional

from agent.medic_incidents import Incident, IncidentLedger

logger = logging.getLogger(__name__)


def _latest_fresh_comment(
    conn: Any, task_id: str, *, after_epoch: float, before_epoch: float,
) -> Optional[tuple[int, float]]:
    """The task's own latest real comment strictly after ``after_epoch`` and at or before
    ``before_epoch`` (a sanity bound against a corrupt future-dated ``created_at`` value --
    SQLite's dynamic typing permits garbage in an INTEGER column same as anywhere else in this
    codebase's own kanban schema), excluding MEDIC's own comments (the same self-amplification-
    guard discipline ``check_mission_silence`` already applies at its own SQL source) -- ``None``
    if no such comment exists. Returns ``(comment_id, created_at)``. Never raises itself (no I/O
    beyond the passed-in connection's own execute, which the caller already guards)."""
    row = conn.execute(
        "SELECT id, created_at FROM task_comments WHERE task_id = ? AND author != 'medic' "
        "AND created_at > ? AND created_at <= ? ORDER BY created_at DESC LIMIT 1",
        (task_id, after_epoch, before_epoch),
    ).fetchone()
    if row is None:
        return None
    return int(row["id"]), float(row["created_at"])


def resolve_recovered_mission_silence_incidents(
    ledger: IncidentLedger, kanban_conn: Any, *, now: Optional[float] = None, thread_store: Any = None,
) -> list[Incident]:
    """One real housekeeping-tick pass: for every currently-open mission_silence incident, check
    whether the underlying task has genuinely recovered (a real, fresh, non-MEDIC comment since
    the incident was detected) and mark it resolved with that real evidence if so.

    ``thread_store`` (an ``agent.medic_interactivity.IncidentThreadStore``, duck-typed here to
    avoid a hard import dependency for callers that don't need two-way interactivity, e.g. tests)
    is optional but strongly expected in production -- when given, an incident with a pending
    interactivity question still in flight (``pending_task_id`` set) is deliberately skipped this
    tick, deferring resolution rather than orphaning that pending answer (see module docstring).
    Omitting it entirely (``None``) is a real, accepted degrade for callers that never touch
    interactivity at all (e.g. isolated tests) -- never a silent data-loss risk in that case, since
    there's no pending question to lose.

    Returns the incidents actually resolved this pass. Never raises -- per-incident isolated
    (one bad row/task must never stop every OTHER incident in the same tick from being correctly
    evaluated), matching ``gateway/medic_watcher.py``'s own Phase 3 discipline exactly.
    """
    now = time.time() if now is None else now
    resolved: list[Incident] = []
    try:
        active = [inc for inc in ledger.active() if inc.trigger_kind == "mission_silence"]
    except Exception:
        logger.exception("medic_resolution: could not read incident ledger state; skipping this tick")
        return resolved

    for incident in active:
        try:
            if thread_store is not None:
                thread = thread_store.get(incident.incident_id)
                if thread is not None and thread.pending_task_id:
                    logger.debug(
                        "medic_resolution: deferring incident %s -- a Slack Q&A answer is still "
                        "pending, resolving now would orphan it", incident.incident_id,
                    )
                    continue
            detected_epoch = incident.detected_at.astimezone(timezone.utc).timestamp()
            fresh = _latest_fresh_comment(
                kanban_conn, incident.session_id, after_epoch=detected_epoch, before_epoch=now,
            )
            if fresh is None:
                continue
            comment_id, comment_created_at = fresh
            resolved_incident = ledger.resolve_with_recovery(
                incident.incident_id,
                evidence_kind="fresh_task_comment",
                evidence_id=f"{incident.session_id}:comment:{comment_id}",
                observed_at=datetime.fromtimestamp(comment_created_at, tz=timezone.utc),
            )
            resolved.append(resolved_incident)
            logger.info(
                "medic_resolution: incident %s resolved (real recovery evidence: task %s comment %s)",
                incident.incident_id, incident.session_id, comment_id,
            )
        except Exception:
            logger.exception(
                "medic_resolution: resolving incident %s failed this tick", incident.incident_id,
            )
    return resolved
