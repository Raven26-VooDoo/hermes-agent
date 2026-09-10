"""MEDIC's Tier 1 bounded stabilize action (ECO-2026-000074 rebuild, 2026-09-09).

The one piece every prior MEDIC candidate round never built, across 10+ attempts -- confirmed by
direct grep across the whole abandoned candidate lineage: no round ever defined, let alone called,
an actual revival function. Detection and reporting existed; nothing ever DID anything.

Scope, matching the locked design's own stated bar exactly, not broader: terminate a confirmed-
stale delegated child, directly verify termination. Nothing else in v1 -- no kanban-worker revival
(that's the already-live supervision layer's job), no gateway restart (too high blast-radius for
a first version). VooDoo's own explicit correction, 2026-09-09: detecting and reporting a problem
is not the goal here -- resolving it and keeping the mission running is, with reporting/escalation
to a human as the fallback for a genuine hard stop, not the default outcome. This module is that
resolution attempt, Tier 1 of the graded response ladder (Decision 10, plan doc) -- if it can't
verify a real fix, the incident escalates to Tier 2 (call the team) rather than silently claiming
success.

Built directly on ``agent.subagent_lifecycle.SubagentLifecycleService``'s real, current API --
verified against the actual module (not assumed from an old design doc): terminal states are
SUCCEEDED / FAILED / CANCELLED / INTERRUPTED (not "DONE", which does not exist as a
SubagentState member).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from agent.subagent_lifecycle import (
    SubagentCancelResult,
    SubagentHandle,
    SubagentLifecycleService,
    SubagentState,
    SubagentStatus,
)

logger = logging.getLogger(__name__)

# A hard interrupt should be fast; 30s is generous slack for it to actually take effect and the
# child's own _run() completion handling to settle, not an expectation that revival normally takes
# this long.
REVIVAL_VERIFY_TIMEOUT_SECONDS = 30.0

# States that mean "nothing left to revive" -- either it already finished on its own (SUCCEEDED/
# FAILED/INTERRUPTED) or our own cancel already took effect and settled (CANCELLED). UNKNOWN means
# the lifecycle service has no record of this handle at all; there's nothing to act on or verify.
_TERMINAL_OR_UNKNOWN = frozenset({
    SubagentState.SUCCEEDED, SubagentState.FAILED, SubagentState.CANCELLED,
    SubagentState.INTERRUPTED, SubagentState.UNKNOWN,
})


@dataclass(frozen=True)
class RevivalOutcome:
    action_taken: bool
    outcome: str  # "not_applicable" | "stabilized" | "escalation_required" -- see Decision 7
    pre_state: SubagentState
    post_state: SubagentState
    cancel_result: SubagentCancelResult | None = None


def attempt_bounded_revival(
    lifecycle_service: SubagentLifecycleService, handle: SubagentHandle, *, reason: str,
) -> RevivalOutcome:
    """Terminate a confirmed-stale delegated child and directly, freshly verify termination.

    Never claims ``stabilized`` from ``cancel()`` returning cleanly or being "accepted" --
    ``cancel()`` only ever sets the record to CANCEL_REQUESTED, a real in-flight request, not a
    settled outcome (verified by reading SubagentLifecycleService.cancel/._run directly: the
    terminal CANCELLED state is only assigned later, once the interrupted child's own run loop
    actually unwinds). ``stabilized`` requires a SECOND, independent ``status()`` read after
    ``wait()`` returns, confirming a genuinely terminal state was reached -- this is what makes
    Decision 7's "never assumed, freshly verified" discipline real here rather than aspirational.
    If that second read isn't terminal (the interrupt didn't take, or verification timed out), the
    outcome is ``escalation_required`` -- an ER handoff to Tier 2, never silently retried into a
    false ``stabilized``.

    Every call into ``lifecycle_service`` is guarded: an exception from the dependency (a host
    hiccup, a broken parent-agent resolver, anything) degrades to ``escalation_required`` rather
    than propagating uncaught (found by independent review -- as first written, a raise here
    crashed whatever called this instead of producing the documented fallback outcome, silently
    defeating the entire "resolve, don't just report" purpose of this module for that one
    incident: a transient failure is exactly a case that must still reach a human, not vanish).
    """
    try:
        pre: SubagentStatus = lifecycle_service.status(handle)
    except Exception:
        logger.exception("medic_revival: status() failed before any action could be attempted for %r", handle)
        return RevivalOutcome(
            action_taken=False, outcome="escalation_required",
            pre_state=SubagentState.UNKNOWN, post_state=SubagentState.UNKNOWN,
        )

    if pre.state in _TERMINAL_OR_UNKNOWN:
        # Already terminal (or the service has no record of it at all) before we ever acted --
        # not a stale child needing revival, and definitely not something a real cancel action
        # can take credit for. Not itself a failure; there was simply nothing to do.
        return RevivalOutcome(action_taken=False, outcome="not_applicable", pre_state=pre.state, post_state=pre.state)

    cancel_result: SubagentCancelResult | None = None
    try:
        cancel_result = lifecycle_service.cancel(handle, reason=reason)
        # Deliberately ignore cancel_result.accepted/.unsupported as the success signal here -- the
        # only thing that determines the outcome is a fresh, independent status read after waiting,
        # not whatever cancel() itself reports about the request being accepted. A race where the
        # child finished on its own between the pre-check and this call (cancel_result.already_terminal)
        # is handled correctly by the same post-check below, with no special-casing needed.
        lifecycle_service.wait(handle, timeout_seconds=REVIVAL_VERIFY_TIMEOUT_SECONDS)
        post: SubagentStatus = lifecycle_service.status(handle)
    except Exception:
        logger.exception(
            "medic_revival: revival action raised for %r (pre_state=%s) -- degrading to "
            "escalation_required rather than crashing the caller", handle, pre.state,
        )
        return RevivalOutcome(
            action_taken=True, outcome="escalation_required",
            pre_state=pre.state, post_state=SubagentState.UNKNOWN, cancel_result=cancel_result,
        )
    verified_dead = post.state in _TERMINAL_OR_UNKNOWN

    return RevivalOutcome(
        action_taken=True,
        outcome="stabilized" if verified_dead else "escalation_required",
        pre_state=pre.state, post_state=post.state, cancel_result=cancel_result,
    )
