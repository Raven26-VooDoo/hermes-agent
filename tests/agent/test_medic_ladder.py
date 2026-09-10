"""agent.medic_ladder -- Decision 10's graded response ladder orchestrator (ECO-2026-000074,
2026-09-10).

Real IncidentLedger, real TierProgressStore, real kanban DB (HERMES_KANBAN_DB + kb.init_db(), the
established real-DB pattern) -- only the revival lifecycle service (Tier 1's own dependency,
already covered by test_medic_revival.py's real state-machine-matching fake) is a controllable
double here, since this file is about ladder SEQUENCING, not revival's own internal correctness.
"""
from __future__ import annotations

from datetime import datetime, timezone

from agent.medic_incidents import IncidentLedger, TriggerObservation
from agent.medic_ladder import (
    DEFAULT_TIER2_ASSIGNEE,
    TIER1_TO_TIER2_SECONDS,
    TIER2_TO_TIER3_SECONDS,
    TIER3_TO_ESCALATION_SECONDS,
    advance_ladder,
)
from agent.medic_tier_progress import TierProgressStore

NOW = datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc)


def _real_board(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    db_path = tmp_path / "medic-ladder.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    return db_path


def _incident(tmp_path, *, trigger_kind="mission_silence", session_id="t_stuck123"):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind=trigger_kind, provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id=f"{session_id}:mission-silence", treatment_authority="report-only:no-process-action",
    )
    incident = ledger.observe(session_id, trigger, observed_at=NOW)
    return ledger, incident


def test_first_call_on_a_non_revival_eligible_incident_skips_tier1_and_records_it(tmp_path, monkeypatch):
    """mission_silence (today's real, dominant signal) has no Tier 1 action --
    the very first ladder call must record tier1_skipped, not silently do
    nothing forever."""
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")

    outcome = advance_ladder(incident, progress_store, now=1000.0)

    assert outcome is not None
    assert outcome.tier == "tier1"
    assert "not applicable" in outcome.detail
    assert progress_store.get(incident.incident_id).last_tier == "tier1_skipped"


def test_tier2_does_not_fire_before_the_tier1_to_tier2_timeout(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    advance_ladder(incident, progress_store, now=1000.0)  # tier1_skipped at t=1000

    outcome = advance_ladder(incident, progress_store, now=1000.0 + TIER1_TO_TIER2_SECONDS - 1)

    assert outcome is None  # not due yet
    assert progress_store.get(incident.incident_id).last_tier == "tier1_skipped"


def test_tier2_fires_a_real_kanban_page_once_its_timeout_elapses(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    advance_ladder(incident, progress_store, now=1000.0)

    outcome = advance_ladder(incident, progress_store, now=1000.0 + TIER1_TO_TIER2_SECONDS)

    assert outcome is not None
    assert outcome.tier == "tier2"
    assert DEFAULT_TIER2_ASSIGNEE in outcome.detail
    progress = progress_store.get(incident.incident_id)
    assert progress.last_tier == "tier2"
    assert progress.tier2_target == DEFAULT_TIER2_ASSIGNEE

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute(
            "SELECT assignee, body FROM tasks WHERE idempotency_key = ?",
            (f"medic-team-{incident.incident_id}",),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    assert row["assignee"] == DEFAULT_TIER2_ASSIGNEE
    assert incident.incident_id in row["body"]


def test_tier2_does_not_re_fire_repeatedly_while_waiting_for_tier3(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    advance_ladder(incident, progress_store, now=1000.0)
    advance_ladder(incident, progress_store, now=1000.0 + TIER1_TO_TIER2_SECONDS)

    outcome = advance_ladder(incident, progress_store, now=1000.0 + TIER1_TO_TIER2_SECONDS + 5)

    assert outcome is None  # tier2 already paged, tier3 timeout not elapsed yet


def test_tier3_dispatches_a_real_claude_worker_once_its_timeout_elapses(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    advance_ladder(incident, progress_store, now=0.0)
    advance_ladder(incident, progress_store, now=TIER1_TO_TIER2_SECONDS)
    tier2_at = TIER1_TO_TIER2_SECONDS

    outcome = advance_ladder(incident, progress_store, now=tier2_at + TIER2_TO_TIER3_SECONDS)

    assert outcome is not None
    assert outcome.tier == "tier3"
    assert progress_store.get(incident.incident_id).last_tier == "tier3"

    from agent.medic_escalation import CLAUDE_REVIEW_ASSIGNEE, CLAUDE_REVIEW_MODEL
    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute(
            "SELECT assignee, model_override FROM tasks WHERE idempotency_key = ?",
            (f"medic-claude-{incident.incident_id}",),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    assert row["assignee"] == CLAUDE_REVIEW_ASSIGNEE
    assert row["model_override"] == CLAUDE_REVIEW_MODEL


def test_hard_stop_escalation_after_tier3_timeout_is_the_final_state(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    advance_ladder(incident, progress_store, now=0.0)
    advance_ladder(incident, progress_store, now=TIER1_TO_TIER2_SECONDS)
    advance_ladder(incident, progress_store, now=TIER1_TO_TIER2_SECONDS + TIER2_TO_TIER3_SECONDS)
    tier3_at = TIER1_TO_TIER2_SECONDS + TIER2_TO_TIER3_SECONDS

    outcome = advance_ladder(incident, progress_store, now=tier3_at + TIER3_TO_ESCALATION_SECONDS)

    assert outcome is not None
    assert outcome.tier == "escalation_required"
    assert progress_store.get(incident.incident_id).last_tier == "escalation_required"

    # Terminal: further calls do nothing more.
    further = advance_ladder(incident, progress_store, now=tier3_at + TIER3_TO_ESCALATION_SECONDS + 99999)
    assert further is None


def test_a_resolved_incident_is_never_advanced(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    ledger.transition(incident.incident_id, "reported", occurred_at=NOW)
    resolved = ledger.resolve_with_recovery(
        incident.incident_id, evidence_kind="fresh_task_comment", evidence_id="c1", observed_at=NOW,
    )
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")

    outcome = advance_ladder(resolved, progress_store, now=1000.0)

    assert outcome is None


def test_revival_eligible_incident_with_no_resolver_also_skips_tier1(tmp_path, monkeypatch):
    """stale_child has no real handle-resolution mechanism wired yet (stated
    gap in the module's own docstring) -- must degrade to the same
    tier1_skipped path, not crash or silently hang forever."""
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path, trigger_kind="stale_child", session_id="sess-child-1")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")

    outcome = advance_ladder(incident, progress_store, now=1000.0, revival_handle_resolver=None)

    assert outcome.tier == "tier1"
    assert progress_store.get(incident.incident_id).last_tier == "tier1_skipped"


def test_revival_eligible_incident_with_a_real_resolver_actually_attempts_tier1(tmp_path, monkeypatch):
    """When a real resolver IS wired (future Milestone 3 work), Tier 1 must
    actually fire for a real stale_child incident."""
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path, trigger_kind="stale_child", session_id="sess-child-2")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")

    from agent.subagent_lifecycle import SubagentCancelResult, SubagentHandle, SubagentState, SubagentStatus

    class _FakeLifecycleService:
        def status(self, handle):
            return SubagentStatus(handle, SubagentState.CANCELLED, updated_at=1000.0)

        def cancel(self, handle, *, reason):
            return SubagentCancelResult(accepted=True, state=SubagentState.CANCEL_REQUESTED)

        def wait(self, handle, *, timeout_seconds=None):
            return None

    handle = SubagentHandle(
        contract_version=1, subagent_id="child-1", parent_session_id="parent-1",
        correlation_id=None, created_at=1000.0, provider=None, model=None, role="leaf",
        depth=1, capability="test",
    )
    # This handle is already terminal (CANCELLED) -- attempt_bounded_revival's own real behavior
    # for an already-terminal handle is "not_applicable", proving the REAL function was actually
    # invoked (not bypassed), not just proving the resolver was called.
    resolver_calls = []

    def resolver(inc):
        resolver_calls.append(inc.incident_id)
        return (_FakeLifecycleService(), handle)

    outcome = advance_ladder(incident, progress_store, now=1000.0, revival_handle_resolver=resolver)

    assert resolver_calls == [incident.incident_id]
    assert outcome.tier == "tier1"
    assert outcome.detail == "not_applicable"  # the real attempt_bounded_revival's real verdict
    assert progress_store.get(incident.incident_id).last_tier == "tier1"  # not "tier1_skipped"


def test_is_still_relevant_false_stops_the_ladder_without_fabricating_a_resolution(tmp_path, monkeypatch):
    """Found while wiring this into the live gateway: 24 real incidents were
    already open at first activation, several referencing kanban debris from
    an abandoned prior build effort. Without this check, every one would
    escalate through Tier 2/3 regardless of whether the underlying task is
    still relevant by the time each timeout elapses."""
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")

    outcome = advance_ladder(incident, progress_store, now=1000.0, is_still_relevant=lambda inc: False)

    assert outcome is None
    assert progress_store.get(incident.incident_id).last_tier is None  # nothing recorded either
    assert incident.state != "resolved"  # not fabricated as resolved -- absence is not evidence


def test_is_still_relevant_true_lets_the_ladder_proceed_normally(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")

    outcome = advance_ladder(incident, progress_store, now=1000.0, is_still_relevant=lambda inc: True)

    assert outcome is not None
    assert outcome.tier == "tier1"


def test_is_still_relevant_is_rechecked_on_every_call_not_just_the_first(tmp_path, monkeypatch):
    """A task that's relevant now but gets archived before Tier 2's own
    timeout elapses must stop the ladder at THAT point too, not just at
    the very first call."""
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    relevant = {"value": True}

    advance_ladder(incident, progress_store, now=1000.0, is_still_relevant=lambda inc: relevant["value"])
    relevant["value"] = False
    outcome = advance_ladder(
        incident, progress_store, now=1000.0 + TIER1_TO_TIER2_SECONDS, is_still_relevant=lambda inc: relevant["value"],
    )

    assert outcome is None
    assert progress_store.get(incident.incident_id).last_tier == "tier1_skipped"  # stayed at tier1


def test_advance_ladder_never_raises_on_a_corrupt_progress_store(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    _, incident = _incident(tmp_path)
    progress_path = tmp_path / "tier-progress.jsonl"
    progress_path.write_text("not json at all\n", encoding="utf-8")
    progress_store = TierProgressStore(progress_path)

    outcome = advance_ladder(incident, progress_store, now=1000.0)  # must not raise

    assert outcome is None
