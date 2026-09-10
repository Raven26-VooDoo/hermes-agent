"""agent.medic_audit_report -- MEDIC's on-demand historical audit report (ECO-2026-000074,
2026-09-10).

Real IncidentLedger + real TierProgressStore (both tmp_path JSONL) -- not mocked. VooDoo's own
direct request, distinct from the weekly per-agent report: a genuine historical view of MEDIC's
OWN accuracy over time, pulled on demand.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from agent.medic_audit_report import (
    AuditSummary,
    build_audit_report,
    collect_audit_summary,
    render_audit_pdf_spec,
)
from agent.medic_incidents import IncidentLedger, TriggerObservation
from agent.medic_tier_progress import TierProgressStore

NOW = datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc)


def _incident(ledger, task_id, *, kind="mission_silence", observed_at=NOW):
    trigger = TriggerObservation(
        kind=kind, provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id=f"{task_id}:{kind}", treatment_authority="report-only:no-process-action",
    )
    return ledger.observe(task_id, trigger, observed_at=observed_at)


# ── IncidentLedger.all() ──

def test_ledger_all_includes_resolved_incidents_active_excludes_them(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = _incident(ledger, "t1")
    ledger.resolve_with_recovery(
        incident.incident_id, evidence_kind="fresh_task_comment",
        evidence_id="t1:comment:1", observed_at=NOW + timedelta(minutes=5),
    )
    assert ledger.active() == []
    all_incidents = ledger.all()
    assert len(all_incidents) == 1
    assert all_incidents[0].state == "resolved"


def test_ledger_all_empty_ledger_returns_empty_list(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    assert ledger.all() == []


# ── collect_audit_summary: pure aggregation over real stores ──

def test_empty_stores_produce_an_honest_zeroed_summary(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    summary = collect_audit_summary(ledger, progress_store, window_end=NOW)
    assert summary.total_incidents == 0
    assert summary.resolved_incidents == 0
    assert summary.median_time_to_resolution_seconds is None
    assert summary.max_time_to_resolution_seconds is None


def test_counts_incidents_by_trigger_kind(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    _incident(ledger, "t1", kind="mission_silence")
    _incident(ledger, "t2", kind="mission_silence")
    _incident(ledger, "top1", kind="heartbeat_loss")
    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))
    assert summary.incidents_by_trigger_kind == {"mission_silence": 2, "heartbeat_loss": 1}
    assert summary.total_incidents == 3


def test_an_incident_that_reached_a_real_tier_counts_as_actionable(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    incident = _incident(ledger, "t_active")
    progress_store.record(incident.incident_id, "tier2", at=NOW.timestamp() + 60, target="oracle")

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))

    assert summary.mission_silence_actionable == 1
    assert summary.mission_silence_blocked_attention_only == 0
    assert summary.tier_distribution == {"tier2": 1}


def test_an_incident_that_never_reached_a_tier_counts_as_blocked_attention_only(tmp_path):
    """The real, direct measure of the team's own alert-fan-out concern -- a mission_silence
    incident that never became escalation-eligible (e.g. the real blocked/no-current-run cases)."""
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    _incident(ledger, "t_blocked")

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))

    assert summary.mission_silence_actionable == 0
    assert summary.mission_silence_blocked_attention_only == 1


def test_non_mission_silence_incidents_never_count_toward_actionable_split(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    _incident(ledger, "top1", kind="heartbeat_loss")
    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))
    assert summary.mission_silence_actionable == 0
    assert summary.mission_silence_blocked_attention_only == 0


def test_resolved_vs_still_open_and_time_to_resolution(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    resolved_incident = _incident(ledger, "t_resolved")
    ledger.resolve_with_recovery(
        resolved_incident.incident_id, evidence_kind="fresh_task_comment",
        evidence_id="t_resolved:comment:1", observed_at=NOW + timedelta(minutes=30),
    )
    _incident(ledger, "t_open")

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))

    assert summary.resolved_incidents == 1
    assert summary.still_open_incidents == 1
    assert summary.median_time_to_resolution_seconds == pytest.approx(1800.0)
    assert summary.max_time_to_resolution_seconds == pytest.approx(1800.0)


def test_window_start_and_end_filter_by_detected_at(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    _incident(ledger, "t_old", observed_at=NOW - timedelta(days=100))
    _incident(ledger, "t_recent", observed_at=NOW)

    summary = collect_audit_summary(
        ledger, progress_store, window_start=NOW - timedelta(days=1), window_end=NOW + timedelta(days=1),
    )

    assert summary.total_incidents == 1


def test_voodoo_slack_delivery_confirmed_vs_failed(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    confirmed = _incident(ledger, "t_confirmed")
    ledger.record_delivery(
        confirmed.incident_id, recipient="VooDoo Slack", provider_message_id="1",
        text="x", readback_text="x", attempted_at=NOW,
    )
    failed = _incident(ledger, "t_failed")
    ledger.record_delivery(
        failed.incident_id, recipient="VooDoo Slack", provider_message_id=None,
        text="x", readback_text=None, attempted_at=NOW, error_code="send_failed",
    )

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))

    assert summary.voodoo_slack_deliveries_confirmed == 1
    assert summary.voodoo_slack_deliveries_failed == 1


def test_only_the_latest_delivery_attempt_per_recipient_counts(tmp_path):
    """A retried send's earlier FAILED attempts must not double-count against an eventually
    confirmed delivery."""
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    incident = _incident(ledger, "t_retried")
    ledger.record_delivery(
        incident.incident_id, recipient="VooDoo Slack", provider_message_id=None,
        text="x", readback_text=None, attempted_at=NOW, error_code="send_failed",
    )
    ledger.record_delivery(
        incident.incident_id, recipient="VooDoo Slack", provider_message_id="1",
        text="x", readback_text="x", attempted_at=NOW + timedelta(minutes=1),
    )

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))

    assert summary.voodoo_slack_deliveries_confirmed == 1
    assert summary.voodoo_slack_deliveries_failed == 0


def test_a_tier_history_read_failure_never_crashes_the_whole_summary(tmp_path, monkeypatch):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    _incident(ledger, "t1")
    _incident(ledger, "t2")

    monkeypatch.setattr(progress_store, "history", lambda incident_id: (_ for _ in ()).throw(RuntimeError("boom")))

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))  # must not raise

    assert summary.total_incidents == 2
    assert summary.mission_silence_blocked_attention_only == 2  # failed history read -> treated as no tier reached


# ── render_audit_pdf_spec: pure ──

def test_spec_states_no_resolved_incidents_honestly(tmp_path):
    summary = AuditSummary(
        window_start=NOW, window_end=NOW, total_incidents=0, incidents_by_trigger_kind={},
        mission_silence_actionable=0, mission_silence_blocked_attention_only=0,
        resolved_incidents=0, still_open_incidents=0,
        median_time_to_resolution_seconds=None, max_time_to_resolution_seconds=None,
        tier_distribution={}, voodoo_slack_deliveries_confirmed=0, voodoo_slack_deliveries_failed=0,
    )
    spec = render_audit_pdf_spec(summary)
    text = json.dumps(spec)
    assert "no resolved incidents yet" in text
    assert "No incidents recorded" in text


def test_spec_includes_the_blocked_attention_noise_measure(tmp_path):
    summary = AuditSummary(
        window_start=NOW, window_end=NOW, total_incidents=5,
        incidents_by_trigger_kind={"mission_silence": 5},
        mission_silence_actionable=1, mission_silence_blocked_attention_only=4,
        resolved_incidents=1, still_open_incidents=4,
        median_time_to_resolution_seconds=1800.0, max_time_to_resolution_seconds=1800.0,
        tier_distribution={"tier2": 1}, voodoo_slack_deliveries_confirmed=5, voodoo_slack_deliveries_failed=0,
    )
    spec = render_audit_pdf_spec(summary)
    text = json.dumps(spec)
    assert "4" in text  # the blocked-attention-only count is present somewhere
    assert "governance-attention" in text.lower() or "blocked" in text.lower()


# ── build_audit_report: real I/O ──

def test_build_audit_report_none_when_vault_unreachable(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    result = build_audit_report(
        vault_root=tmp_path / "does-not-exist", ledger=ledger, progress_store=progress_store,
    )
    assert result is None


def test_build_audit_report_files_real_json_and_pdf(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    incident = _incident(ledger, "t1")
    progress_store.record(incident.incident_id, "tier2", at=NOW.timestamp() + 60, target="oracle")
    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_audit_report(vault_root=vault, ledger=ledger, progress_store=progress_store)

    assert result is not None
    assert result.json_path.exists()
    assert result.json_path.parent == vault / "03 Areas" / "MEDIC Responses" / "_audit"
    spec = json.loads(result.json_path.read_text(encoding="utf-8"))
    assert "MEDIC Historical Audit Report" in json.dumps(spec)
    assert result.summary.total_incidents == 1


def test_build_audit_report_pdf_render_failure_still_keeps_the_real_json(tmp_path, monkeypatch):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    vault = tmp_path / "vault"
    vault.mkdir()

    import agent.medic_audit_report as mar
    monkeypatch.setattr(mar, "_load_build_pdf", lambda: (lambda spec, out: 2))

    result = build_audit_report(vault_root=vault, ledger=ledger, progress_store=progress_store)

    assert result is not None
    assert result.pdf_path is None
    assert "reportlab" in result.pdf_error
    assert result.json_path.exists()


# ── real BLOCKER found by independent review: fast-recovering active workers were
# misclassified as blocked-attention-only noise, because the live tick used to run resolution
# BEFORE the ladder loop -- fixed by reordering gateway/run.py's _housekeeping_medic_tick so the
# ladder always gets first look at ledger.active(). This pins the FIXED ordering's real effect on
# this report's own headline number, using the real agent.medic_ladder module directly (not a
# stand-in), matching how the fix was actually verified live. ──

def test_a_fast_recovering_active_worker_is_correctly_classified_actionable_with_the_fixed_ordering(tmp_path, monkeypatch):
    from agent.medic_ladder import advance_ladder
    from agent.medic_resolution import resolve_recovered_mission_silence_incidents
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc

    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "audit-ordering.db"))
    kb.init_db()

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    incident = _incident(ledger, "t_fast_recovery")

    conn = kbc.connect()
    try:
        conn.execute(
            "INSERT INTO tasks (id, title, body, status, assignee, created_at) "
            "VALUES ('t_fast_recovery', 'x', 'x', 'running', 'tron', 0)"
        )
        kb.add_comment(conn, "t_fast_recovery", "tron", "back already, false alarm")
        after = NOW.timestamp() + 15
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_fast_recovery'", (after,))
        conn.commit()
    finally:
        conn.close()

    # The fixed real tick ordering: ladder ALWAYS runs first, on every currently-open incident,
    # before resolution ever gets a chance to remove anything from ledger.active(). is_still_relevant
    # here stands in for the real _medic_incident_relevance_check's own verdict for a genuine
    # active worker (status=='running' AND current_run_id is not None) -- not re-testing that
    # check itself, which has its own dedicated coverage elsewhere.
    for open_incident in ledger.active():
        advance_ladder(
            open_incident, progress_store, now=NOW.timestamp() + 10,
            is_still_relevant=lambda inc: True,
        )
    # THEN resolution runs, against the same real kanban DB -- the task already has a fresh
    # recovery comment by this point, exactly the "recovers quickly" scenario the bug was found
    # against.
    conn = kbc.connect()
    try:
        resolve_recovered_mission_silence_incidents(ledger, conn, now=NOW.timestamp() + 20)
    finally:
        conn.close()
    assert ledger.get(incident.incident_id).state == "resolved"  # sanity: it really did resolve

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))

    assert summary.mission_silence_actionable == 1
    assert summary.mission_silence_blocked_attention_only == 0


# ── delivery-attempt "most recent" ordering (found by independent review: wall-clock comparison
# is not safe -- a real NTP-style backward step can invert which attempt looks "latest") ──

def test_most_recent_delivery_is_determined_by_ledger_order_not_wall_clock(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    incident = _incident(ledger, "t_ntp_step")
    # Recorded in real order: failed first, confirmed second -- but the SECOND attempt's own
    # wall-clock timestamp is EARLIER (a plausible NTP correction), which a naive
    # max-by-attempted_at comparison would get backwards.
    ledger.record_delivery(
        incident.incident_id, recipient="VooDoo Slack", provider_message_id=None,
        text="x", readback_text=None, attempted_at=NOW, error_code="send_failed",
    )
    ledger.record_delivery(
        incident.incident_id, recipient="VooDoo Slack", provider_message_id="1",
        text="x", readback_text="x", attempted_at=NOW - timedelta(minutes=5),
    )

    summary = collect_audit_summary(ledger, progress_store, window_end=NOW + timedelta(days=1))

    assert summary.voodoo_slack_deliveries_confirmed == 1
    assert summary.voodoo_slack_deliveries_failed == 0


# ── timezone-awareness guard (found by independent review) ──

def test_a_naive_window_start_raises_a_clear_error_not_a_confusing_typeerror(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    naive = datetime(2026, 1, 1)  # no tzinfo
    with pytest.raises(ValueError, match="timezone-aware"):
        collect_audit_summary(ledger, progress_store, window_start=naive)


def test_a_naive_window_end_raises_a_clear_error_not_a_confusing_typeerror(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    naive = datetime(2026, 1, 1)  # no tzinfo
    with pytest.raises(ValueError, match="timezone-aware"):
        collect_audit_summary(ledger, progress_store, window_end=naive)
