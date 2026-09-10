"""MEDIC's Decision 10 graded response ladder orchestrator (ECO-2026-000074, 2026-09-10).

VooDoo's own explicit, standing correction: detecting and reporting an incident is not the goal.
Resolving it and keeping the mission running is -- reporting/escalation to a human is the fallback
for a genuine hard stop, not the default outcome. `gateway.medic_watcher.run_watcher_tick` (the
connector) only detects and opens incidents in the ledger; this module is what actually ACTS on an
open incident, tier by tier, using the already-built, already-independently-reviewed action
modules: `agent.medic_revival` (Tier 1), `agent.medic_escalation` (Tiers 2/3).

Tiers, timeouts reused from what's already locked elsewhere in this design (not invented here):
  - Tier 1 -- MEDIC's own bounded action (`attempt_bounded_revival`). Scope-matched only to
    `stale_child` incidents; every other trigger kind skips Tier 1 immediately (a scope mismatch,
    not a timeout -- Decision 10's own documented behavior).
  - Tier 1 -> Tier 2: 60 seconds.
  - Tier 2 -- page the team (`page_team`). 30 minutes -> Tier 3.
  - Tier 3 -- dispatch a Claude specialist (`request_claude_review`). 2 hours -> hard-stop
    escalation (a human must act; this module's own job ends there).

**Explicit, stated judgment call, not silently guessed:** Tier 2's paging target. No real
director-succession/escalation-chain concept exists anywhere in this codebase (confirmed directly
-- no such structure in any profile SOUL.md, kanban schema, or governance doc). ORACLE's own real
SOUL.md describes itself as "VooDoo's accountable Programme and Mission-Control Director... for
readiness, standards, accountability, mission execution, enterprise portfolio control, and chaos
reduction" -- not as a formal escalation fallback, but its OWN stated responsibilities are exactly
the shape of "a mission has gone silent, something needs to happen." Used here as Tier 2's default
target on that basis. Flagged for review; changing `DEFAULT_TIER2_ASSIGNEE` is the entire blast
radius if a different target is wanted.

**Explicit, stated gap, not silently glossed over:** Tier 1 has no real trigger source live today.
`stale_child` detection (Milestone 3's overlap-resolution work, consuming
`supervision.incident_pipeline.list_incidents()`) is not built -- nothing in the currently-live
system ever opens a `stale_child` incident, so Tier 1 never actually fires yet, regardless of how
this module is wired. `revival_handle_resolver` is accepted as an optional hook specifically so
that gap can be closed later without touching this module's own ladder logic again; passing `None`
(today's real, honest state) means every incident skips straight past Tier 1.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

from agent.medic_escalation import page_team, request_claude_review
from agent.medic_incidents import Incident
from agent.medic_revival import attempt_bounded_revival
from agent.medic_tier_progress import TierProgress, TierProgressStore

logger = logging.getLogger(__name__)

TIER1_TO_TIER2_SECONDS = 60.0
TIER2_TO_TIER3_SECONDS = 30 * 60.0
TIER3_TO_ESCALATION_SECONDS = 2 * 60 * 60.0

# See the module docstring's own "explicit, stated judgment call" section.
DEFAULT_TIER2_ASSIGNEE = "oracle"

_REVIVAL_ELIGIBLE_TRIGGER_KINDS = frozenset({"stale_child"})


@dataclass(frozen=True)
class LadderOutcome:
    incident_id: str
    tier: str  # "tier1" | "tier2" | "tier3" | "escalation_required"
    detail: str


def _briefing(incident: Incident) -> str:
    return (
        f"MEDIC incident {incident.incident_id}: {incident.trigger_kind} on {incident.session_id} "
        f"(evidence: {incident.evidence_id})."
    )


def advance_ladder(
    incident: Incident,
    progress_store: TierProgressStore,
    *,
    now: Optional[float] = None,
    revival_handle_resolver: Optional[Callable[[Incident], Optional[tuple[Any, Any]]]] = None,
    is_still_relevant: Optional[Callable[[Incident], bool]] = None,
    board: Optional[str] = None,
) -> Optional[LadderOutcome]:
    """Decide and execute the next Decision 10 tier action for ONE open incident, if one is due.

    Returns ``None`` when nothing is due yet (already handled this tier, still within the current
    tier's own timeout window, the incident is already resolved, or ``is_still_relevant`` says the
    underlying condition no longer holds -- the caller should not treat ``None`` as an error, it
    is the overwhelmingly common, correct steady-state result.

    ``is_still_relevant``, if given, is checked BEFORE any tier action: a real, live check (e.g.
    "is this kanban task still running/blocked, or was it archived/completed since the incident
    opened") that lets the ladder stop escalating an incident whose real-world trigger condition
    has gone away, without fabricating a "resolved" claim this module has no real evidence for
    (``IncidentLedger.resolve_absent``'s own documented stance: absence is not recovery evidence --
    the incident legitimately stays "open" in the ledger, this just stops the LADDER from acting
    on it further). Found necessary while wiring this into the live gateway: 24 real incidents
    already open from this install's own first activation tick, several referencing kanban tasks
    that are debris from an abandoned prior MEDIC build effort -- without this check, EVERY one of
    them would escalate through Tier 2 (paging a real director) and eventually Tier 3 (dispatching
    a real Claude worker) regardless of whether the underlying task is still relevant by the time
    each timeout elapses.

    Never raises: every real action call (`attempt_bounded_revival`/`page_team`/
    `request_claude_review`) is already independently reviewed as exception-safe by design; this
    function additionally guards the whole body so a `TierProgressStore` failure (a corrupt file,
    disk trouble) degrades to "nothing done this tick" rather than crashing the caller.
    """
    try:
        return _advance_ladder(
            incident, progress_store, now=now, revival_handle_resolver=revival_handle_resolver,
            is_still_relevant=is_still_relevant, board=board,
        )
    except Exception:
        logger.exception("medic_ladder: advance_ladder failed for incident %r", incident.incident_id)
        return None


def _advance_ladder(
    incident: Incident,
    progress_store: TierProgressStore,
    *,
    now: Optional[float],
    revival_handle_resolver: Optional[Callable[[Incident], Optional[tuple[Any, Any]]]],
    is_still_relevant: Optional[Callable[[Incident], bool]],
    board: Optional[str],
) -> Optional[LadderOutcome]:
    if incident.state == "resolved":
        return None
    if is_still_relevant is not None and not is_still_relevant(incident):
        return None
    now = time.time() if now is None else now
    progress = progress_store.get(incident.incident_id)

    if progress.last_tier is None:
        return _attempt_tier1_or_skip(incident, progress_store, now=now, revival_handle_resolver=revival_handle_resolver)

    # max(0, ...) -- found by independent review: a backward wall-clock step (NTP correction)
    # after a tier was recorded could otherwise leave last_tier_at in the future relative to a
    # later tick's `now`, producing a negative elapsed time. That already fails in the SAFE
    # direction on its own (never wrongly escalates early), but clamping removes the ambiguity
    # outright rather than relying on a negative number happening to compare correctly everywhere.
    elapsed = max(0.0, now - progress.last_tier_at) if progress.last_tier_at is not None else 0.0

    if progress.last_tier in ("tier1", "tier1_skipped"):
        if elapsed < TIER1_TO_TIER2_SECONDS:
            return None
        return _page_team(incident, progress_store, now=now, board=board)

    if progress.last_tier == "tier2":
        if elapsed < TIER2_TO_TIER3_SECONDS:
            return None
        return _dispatch_specialist(incident, progress_store, now=now, board=board)

    if progress.last_tier == "tier3":
        if elapsed < TIER3_TO_ESCALATION_SECONDS:
            return None
        progress_store.record(incident.incident_id, "escalation_required", at=now)
        return LadderOutcome(incident.incident_id, "escalation_required", "hard stop -- human required")

    # "escalation_required" is terminal for this ladder -- already at the human-required end
    # state, nothing further for this module to do.
    return None


def _attempt_tier1_or_skip(
    incident: Incident, progress_store: TierProgressStore, *, now: float,
    revival_handle_resolver: Optional[Callable[[Incident], Optional[tuple[Any, Any]]]],
) -> Optional[LadderOutcome]:
    resolved = None
    if incident.trigger_kind in _REVIVAL_ELIGIBLE_TRIGGER_KINDS and revival_handle_resolver is not None:
        resolved = revival_handle_resolver(incident)

    if resolved is None:
        # Scope mismatch (most trigger kinds) OR no real handle-resolution mechanism wired yet
        # (stale_child today -- see the module docstring's own stated gap). Either way, Tier 1
        # genuinely does not apply right now; record the skip so Tier 2 becomes eligible after
        # its own timeout, same as if Tier 1 had been attempted and failed.
        progress_store.record(incident.incident_id, "tier1_skipped", at=now)
        return LadderOutcome(incident.incident_id, "tier1", "not applicable -- skipped to tier 2 eligibility")

    lifecycle_service, handle = resolved
    outcome = attempt_bounded_revival(lifecycle_service, handle, reason=f"medic:{incident.incident_id}")
    progress_store.record(incident.incident_id, "tier1", at=now)
    return LadderOutcome(incident.incident_id, "tier1", outcome.outcome)


def _page_team(incident: Incident, progress_store: TierProgressStore, *, now: float, board: Optional[str]) -> LadderOutcome:
    result = page_team(
        incident_id=incident.incident_id, affected_task_id=incident.session_id,
        briefing=_briefing(incident), assignee=DEFAULT_TIER2_ASSIGNEE, board=board,
    )
    progress_store.record(incident.incident_id, "tier2", at=now, target=result.assignee)
    return LadderOutcome(incident.incident_id, "tier2", f"paged {result.assignee} ({result.task_id})")


def _dispatch_specialist(incident: Incident, progress_store: TierProgressStore, *, now: float, board: Optional[str]) -> LadderOutcome:
    result = request_claude_review(
        incident_id=incident.incident_id, affected_task_id=incident.session_id,
        briefing=_briefing(incident) + " Team did not resolve within the Tier 2 window.", board=board,
    )
    progress_store.record(incident.incident_id, "tier3", at=now)
    return LadderOutcome(incident.incident_id, "tier3", f"dispatched specialist ({result.task_id})")
