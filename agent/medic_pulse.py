"""Deterministic MEDIC pulse evaluator (ECO-2026-000074 rebuild, 2026-09-09).

Non-LLM. No I/O. Tests A-D bind to this function so the live housekeeping hook cannot drift from
this decision logic.

Field set corrected from the prior candidate for this rebuild's actual scope (see the plan doc's
"real decision" and "verification correction" sections for the full reasoning):

- ``lease_stale`` is dropped entirely. Kanban-worker/lease health is now the supervision layer's
  job (``supervision/incident_pipeline.py``, live on ``main``, proven 2.7s real-tested PID-death
  detection) -- MEDIC consumes its incidents directly in the watcher rather than re-deriving
  staleness here. This is not the same signal moved to a different field; it's the same ground
  covered by a better mechanism elsewhere, so re-adding it here would be exactly the duplicate
  detection this rebuild exists to avoid.
- ``eco_governance_blocked`` / ``eco_governance_is_correct_1_6_refuse`` are dropped entirely. The
  module they observed (``agent/eco_governance.py``) fell out of `main` during the prior effort's
  own churn and is out of scope for this rebuild by explicit decision -- not silently reinterpreted
  as something else.
- ``child_stale`` is kept as a field, but has no real detection wired to it yet -- that lands in
  Milestone 4 alongside the actual revival action it exists to trigger (there's no reason to
  detect a stale child before MEDIC can do anything about it). Same honest-disclosure discipline
  the original design doc used for this exact field: a field that always evaluates False before
  its detector is built is not itself a bug, but claiming it's "done" would be one.
- ``process_alive`` is kept but currently always True by construction for v1: if this evaluator is
  running at all, the process it's running in is definitionally alive. Real value here needs a
  separate watchdog process observing the gateway from outside it (the same pattern
  ``supervision/independent_detector.py`` already uses for kanban workers) -- out of scope for now,
  not faked.
- ``mission_silent`` (added building the Milestone 2 connector, 2026-09-09) is the actual primary
  Job 1 signal per VooDoo's own direct correction: a delegated, dispatched kanban task going
  silent for hours, independent of whether the underlying process is technically alive
  (``gateway.medic_watcher.check_mission_silence``, real ``task_comments``/``tasks.started_at``
  columns). Distinct from ``heartbeat_ok``/``child_stale`` -- it's about a TASK never reporting in,
  not a SESSION's own liveness -- so it always trips ``is_911`` unconditionally, same as
  ``tool_guardrail_block``, never gated behind a cycle count of its own.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

DEFAULT_MISSED_CYCLES_THRESHOLD = 3
RENOTIFY_SECONDS = 30 * 60
REESCALATE_AFTER_ACK_SECONDS = 2 * 60 * 60


@dataclass(frozen=True)
class PulseSnapshot:
    heartbeat_ok: bool
    missed_heartbeat_cycles: int
    child_stale: bool
    tool_guardrail_block: bool
    process_alive: bool
    # The most recent real evidence timestamp behind whichever trigger THIS snapshot represents --
    # a top-level session's last heartbeat activity for a heartbeat-shaped snapshot, or a silent
    # kanban task's own last-reported-at for a mission_silent one. One shared field, not two,
    # since a single snapshot only ever carries one trigger's worth of "when was this last seen
    # healthy" evidence in this connector's design (see gateway.medic_watcher's tick function).
    heartbeat_source_observed_at: Optional[float] = None
    mission_silent: bool = False


@dataclass(frozen=True)
class IncidentState:
    status: str  # none|reported|acknowledged|resolved
    seconds_since_last_notify: Optional[int] = None
    seconds_since_ack: Optional[int] = None
    voodoo_present: bool = False


def is_911(snap: PulseSnapshot, missed_threshold: int = DEFAULT_MISSED_CYCLES_THRESHOLD) -> bool:
    if not snap.process_alive:
        return True
    if snap.tool_guardrail_block:
        return True
    if snap.child_stale:
        return True
    if snap.mission_silent:
        return True
    if snap.heartbeat_ok:
        return False
    return snap.missed_heartbeat_cycles >= missed_threshold


def should_notify(is_trigger: bool, incident: IncidentState) -> bool:
    if not is_trigger:
        return False
    if incident.status in ("", "none", "resolved"):
        return True
    if incident.status == "reported":
        age = incident.seconds_since_last_notify
        return age is None or age >= RENOTIFY_SECONDS
    if incident.status == "acknowledged":
        if incident.voodoo_present:
            return True
        age = incident.seconds_since_ack
        return age is not None and age >= REESCALATE_AFTER_ACK_SECONDS
    return False
