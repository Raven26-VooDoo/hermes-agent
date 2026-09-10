"""agent.medic_revival -- the actual stabilize/revival action (ECO-2026-000074 rebuild, 2026-09-09).

Tests against a controllable fake SubagentLifecycleService double matching the real service's
actual state machine (verified directly against agent/subagent_lifecycle.py -- cancel() only ever
sets CANCEL_REQUESTED, never a terminal state itself; the real terminal states are SUCCEEDED,
FAILED, CANCELLED, INTERRUPTED, not "DONE"). The genuine live end-to-end test (a real delegated
child, frozen out-of-band, independently confirmed gone) is Milestone 4's real-test step, not a
unit test -- this file pins the decision logic itself.
"""
from __future__ import annotations

from agent.medic_revival import RevivalOutcome, attempt_bounded_revival
from agent.subagent_lifecycle import (
    SubagentCancelResult,
    SubagentHandle,
    SubagentState,
    SubagentStatus,
)


def _handle(subagent_id="child-1"):
    return SubagentHandle(
        contract_version=1, subagent_id=subagent_id, parent_session_id="parent-1",
        correlation_id=None, created_at=1000.0, provider=None, model=None, role="leaf",
        depth=1, capability="test",
    )


class _FakeLifecycleService:
    """Mimics the real service's actual sequencing: cancel() moves state to CANCEL_REQUESTED
    only, never straight to a terminal state; a configurable `settles_to` state is what status()
    reports AFTER wait() is called, matching how the real _run() only assigns the final terminal
    state once the interrupted child's own run loop actually unwinds."""

    def __init__(self, *, initial_state, settles_to=None):
        self.state = initial_state
        self.settles_to = settles_to
        self.cancel_calls = []
        self.wait_calls = []
        self._waited = False

    def status(self, handle):
        state = self.settles_to if (self._waited and self.settles_to is not None) else self.state
        return SubagentStatus(handle, state, updated_at=1000.0)

    def cancel(self, handle, *, reason):
        self.cancel_calls.append((handle, reason))
        self.state = SubagentState.CANCEL_REQUESTED
        return SubagentCancelResult(accepted=True, state=SubagentState.CANCEL_REQUESTED)

    def wait(self, handle, *, timeout_seconds=None):
        self.wait_calls.append(timeout_seconds)
        self._waited = True
        return None  # attempt_bounded_revival doesn't use wait()'s own return value


def test_already_terminal_child_is_not_applicable_no_action_taken():
    """A child that already finished (or was already gone) before MEDIC ever
    looked isn't a stale child needing revival -- must not attempt a cancel
    or claim any outcome about it."""
    for state in (SubagentState.SUCCEEDED, SubagentState.FAILED, SubagentState.CANCELLED,
                  SubagentState.INTERRUPTED, SubagentState.UNKNOWN):
        service = _FakeLifecycleService(initial_state=state)
        outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")
        assert outcome.action_taken is False
        assert outcome.outcome == "not_applicable"
        assert outcome.pre_state == state
        assert outcome.post_state == state
        assert service.cancel_calls == []


def test_stale_running_child_gets_cancelled_and_verified_stabilized():
    """The real success path: RUNNING -> cancel -> wait -> settles to
    CANCELLED -> verified via a fresh, independent status() read."""
    service = _FakeLifecycleService(initial_state=SubagentState.RUNNING, settles_to=SubagentState.CANCELLED)
    outcome = attempt_bounded_revival(service, _handle(), reason="medic:confirmed_stale:heartbeat_miss=5")
    assert outcome.action_taken is True
    assert outcome.outcome == "stabilized"
    assert outcome.pre_state == SubagentState.RUNNING
    assert outcome.post_state == SubagentState.CANCELLED
    assert len(service.cancel_calls) == 1
    assert service.cancel_calls[0][1] == "medic:confirmed_stale:heartbeat_miss=5"
    assert len(service.wait_calls) == 1


def test_never_claims_stabilized_from_cancel_acceptance_alone():
    """The core discipline this module exists to enforce: cancel() being
    "accepted" is NOT evidence of a real fix. If the post-wait status read
    is still not terminal (the interrupt didn't actually take), this must
    escalate, never assume success from the request having been accepted."""
    service = _FakeLifecycleService(initial_state=SubagentState.RUNNING, settles_to=SubagentState.RUNNING)
    outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")
    assert outcome.action_taken is True
    assert outcome.outcome == "escalation_required"
    assert outcome.post_state == SubagentState.RUNNING


def test_race_child_finishes_on_its_own_between_precheck_and_cancel():
    """A child that completes (SUCCEEDED, not crashed) in the window between
    our pre-check and the cancel() call is still correctly resolved by the
    post-check -- no special-casing needed, and this must not be reported
    as a MEDIC-caused stabilization of a real problem."""
    service = _FakeLifecycleService(initial_state=SubagentState.RUNNING, settles_to=SubagentState.SUCCEEDED)
    outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")
    assert outcome.outcome == "stabilized"
    assert outcome.post_state == SubagentState.SUCCEEDED


def test_starting_and_pending_states_are_treated_as_live_not_already_terminal():
    """STARTING/PENDING are real, non-terminal states in the actual state
    machine -- a child that hasn't reached RUNNING yet is still alive and
    revival-eligible, not "not_applicable"."""
    for state in (SubagentState.PENDING, SubagentState.STARTING):
        service = _FakeLifecycleService(initial_state=state, settles_to=SubagentState.CANCELLED)
        outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")
        assert outcome.action_taken is True
        assert outcome.outcome == "stabilized"


def test_cancel_result_is_captured_on_the_outcome_for_the_eventual_report():
    service = _FakeLifecycleService(initial_state=SubagentState.RUNNING, settles_to=SubagentState.CANCELLED)
    outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")
    assert outcome.cancel_result is not None
    assert outcome.cancel_result.accepted is True


def test_not_applicable_outcome_has_no_cancel_result():
    service = _FakeLifecycleService(initial_state=SubagentState.SUCCEEDED)
    outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")
    assert outcome.cancel_result is None


def test_exception_from_status_before_any_action_degrades_to_escalation_not_a_crash():
    """Found by independent review against the REAL service: a raise from
    the lifecycle service's own dependencies (e.g. a broken parent-agent
    resolver) propagated fully uncaught, silently defeating the entire
    "resolve, don't just report" purpose for that one incident -- a
    transient failure is exactly a case that must still reach a human via
    escalation, not vanish as an unhandled exception."""
    class _BoomOnStatus:
        def status(self, handle):
            raise RuntimeError("host hiccup")

    outcome = attempt_bounded_revival(_BoomOnStatus(), _handle(), reason="medic:test")  # must not raise
    assert outcome.outcome == "escalation_required"
    assert outcome.pre_state == SubagentState.UNKNOWN
    assert outcome.post_state == SubagentState.UNKNOWN


def test_exception_from_cancel_after_a_real_pre_check_degrades_to_escalation():
    class _BoomOnCancel(_FakeLifecycleService):
        def cancel(self, handle, *, reason):
            raise RuntimeError("cancel blew up")

    service = _BoomOnCancel(initial_state=SubagentState.RUNNING)
    outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")  # must not raise
    assert outcome.action_taken is True
    assert outcome.outcome == "escalation_required"
    assert outcome.pre_state == SubagentState.RUNNING
    assert outcome.post_state == SubagentState.UNKNOWN
    assert outcome.cancel_result is None  # cancel() never returned anything to capture


def test_exception_from_final_status_check_still_preserves_the_real_cancel_result():
    """cancel() itself succeeded (a real result exists) but the final
    verification status() call blew up -- the outcome must still degrade
    to escalation_required, but should not throw away the real
    cancel_result it already obtained."""
    class _BoomOnFinalStatus(_FakeLifecycleService):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            self._status_calls = 0

        def status(self, handle):
            self._status_calls += 1
            if self._status_calls == 1:
                return super().status(handle)  # the pre-check succeeds
            raise RuntimeError("final verification blew up")

    service = _BoomOnFinalStatus(initial_state=SubagentState.RUNNING)
    outcome = attempt_bounded_revival(service, _handle(), reason="medic:test")  # must not raise
    assert outcome.outcome == "escalation_required"
    assert outcome.post_state == SubagentState.UNKNOWN
    assert outcome.cancel_result is not None
    assert outcome.cancel_result.accepted is True


def test_revival_uses_the_real_verify_timeout_constant():
    from agent.medic_revival import REVIVAL_VERIFY_TIMEOUT_SECONDS
    service = _FakeLifecycleService(initial_state=SubagentState.RUNNING, settles_to=SubagentState.CANCELLED)
    attempt_bounded_revival(service, _handle(), reason="medic:test")
    assert service.wait_calls == [REVIVAL_VERIFY_TIMEOUT_SECONDS]
