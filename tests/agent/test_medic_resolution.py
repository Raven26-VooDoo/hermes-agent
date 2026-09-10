"""agent.medic_resolution -- closing ORACLE's own independently-found gap (t_705d2709, comment
953): no MEDIC incident was ever durably marked resolved in production (ECO-2026-000074,
2026-09-10).

Real IncidentLedger (tmp_path JSONL) + real kanban DB (HERMES_KANBAN_DB + kb.init_db(), the
established real-DB pattern throughout this codebase's kanban test suite) -- not mocked.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone

import pytest

from agent.medic_incidents import IncidentLedger, TriggerObservation
from agent.medic_resolution import resolve_recovered_mission_silence_incidents

NOW = datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc)


def _real_board(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb
    db_path = tmp_path / "medic-resolution.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    return db_path


def _real_conn():
    from hermes_cli import kanban_db_connect as kbc
    return kbc.connect()


def _insert_task(conn, task_id, *, status="blocked"):
    """Direct SQL insert, not kb.create_task() -- create_task() generates its OWN random id, but
    these tests need the task's id to match the incident's own session_id exactly."""
    conn.execute(
        "INSERT INTO tasks (id, title, body, status, assignee, created_at) "
        "VALUES (?, 'x', 'x', ?, 'tron', 0)",
        (task_id, status),
    )
    conn.commit()


def _mission_silence_incident(tmp_path, task_id):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id=f"{task_id}:mission-silence", treatment_authority="report-only:no-process-action",
    )
    incident = ledger.observe(task_id, trigger, observed_at=NOW)
    return ledger, incident


def test_a_task_with_a_genuine_fresh_comment_since_detection_gets_resolved(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger, incident = _mission_silence_incident(tmp_path, "t_recovered")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_recovered")
    finally:
        conn.close()
    # Real comment created AFTER the incident's own detected_at.
    after = NOW.timestamp() + 300
    conn = _real_conn()
    try:
        kb.add_comment(conn, "t_recovered", "tron", "back online, here's the status")
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_recovered'", (after,))
        conn.commit()
    finally:
        conn.close()

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=after + 10)
    finally:
        conn.close()

    assert [r.incident_id for r in resolved] == [incident.incident_id]
    assert ledger.get(incident.incident_id).state == "resolved"


def test_a_task_with_no_new_comment_is_never_resolved(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger, incident = _mission_silence_incident(tmp_path, "t_still_silent")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_still_silent")
    finally:
        conn.close()

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=NOW.timestamp() + 999999)
    finally:
        conn.close()

    assert resolved == []
    assert ledger.get(incident.incident_id).state != "resolved"


def test_a_comment_from_before_detection_does_not_count_as_recovery(tmp_path, monkeypatch):
    """Only comments AFTER the incident was detected are genuine recovery evidence -- an old
    comment that predates the silence itself proves nothing about whether it recovered."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger, incident = _mission_silence_incident(tmp_path, "t_stale_comment")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_stale_comment")
        kb.add_comment(conn, "t_stale_comment", "tron", "old status update")
        before = NOW.timestamp() - 999999
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_stale_comment'", (before,))
        conn.commit()
    finally:
        conn.close()

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=NOW.timestamp() + 999999)
    finally:
        conn.close()

    assert resolved == []


def test_medics_own_comment_never_counts_as_recovery_evidence(tmp_path, monkeypatch):
    """Self-amplification guard, same discipline as check_mission_silence's own SQL exclusion --
    MEDIC commenting on a task it's watching must never look like the task recovering."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger, incident = _mission_silence_incident(tmp_path, "t_medic_commented")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_medic_commented")
        kb.add_comment(conn, "t_medic_commented", "medic", "MEDIC's own briefing/notice")
        after = NOW.timestamp() + 300
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_medic_commented'", (after,))
        conn.commit()
    finally:
        conn.close()

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=after + 10)
    finally:
        conn.close()

    assert resolved == []


def test_non_mission_silence_incidents_are_never_touched(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="heartbeat_loss", provenance="hermes_state.sessions.last_active",
        evidence_id="top1:heartbeat-loss", treatment_authority="report-only:no-process-action",
    )
    incident = ledger.observe("top1", trigger, observed_at=NOW)

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=NOW.timestamp() + 999999)
    finally:
        conn.close()

    assert resolved == []
    assert ledger.get(incident.incident_id).state != "resolved"


def test_multiple_incidents_one_bad_row_does_not_stop_the_others(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger_a = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_a:mission-silence", treatment_authority="report-only:no-process-action",
    )
    trigger_b = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_b:mission-silence", treatment_authority="report-only:no-process-action",
    )
    incident_a = ledger.observe("t_a", trigger_a, observed_at=NOW)
    incident_b = ledger.observe("t_b", trigger_b, observed_at=NOW)
    conn = _real_conn()
    try:
        _insert_task(conn, "t_a")
        _insert_task(conn, "t_b")
        kb.add_comment(conn, "t_b", "tron", "recovered")
        after = NOW.timestamp() + 300
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_b'", (after,))
        conn.commit()
    finally:
        conn.close()

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=after + 10)
    finally:
        conn.close()

    assert [r.incident_id for r in resolved] == [incident_b.incident_id]
    assert ledger.get(incident_a.incident_id).state != "resolved"
    assert ledger.get(incident_b.incident_id).state == "resolved"


def test_a_genuine_raise_for_one_incident_does_not_stop_a_sibling_from_resolving(tmp_path, monkeypatch):
    """Found by independent review: prior coverage only exercised normal filtering (one
    incident's comment present, one absent), never a genuine exception from inside the
    per-incident try block -- this pins the actual isolation claim."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger_a = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_boom:mission-silence", treatment_authority="report-only:no-process-action",
    )
    trigger_b = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_healthy:mission-silence", treatment_authority="report-only:no-process-action",
    )
    incident_boom = ledger.observe("t_boom", trigger_a, observed_at=NOW)
    incident_healthy = ledger.observe("t_healthy", trigger_b, observed_at=NOW)
    conn = _real_conn()
    try:
        _insert_task(conn, "t_boom")
        _insert_task(conn, "t_healthy")
        kb.add_comment(conn, "t_boom", "tron", "recovered")
        kb.add_comment(conn, "t_healthy", "tron", "recovered")
        after = NOW.timestamp() + 300
        conn.execute("UPDATE task_comments SET created_at = ?", (after,))
        conn.commit()
    finally:
        conn.close()

    real_resolve = ledger.resolve_with_recovery
    def _boom(incident_id, **kwargs):
        if incident_id == incident_boom.incident_id:
            raise RuntimeError("simulated failure resolving this one incident")
        return real_resolve(incident_id, **kwargs)
    monkeypatch.setattr(ledger, "resolve_with_recovery", _boom)

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=after + 10)  # must not raise
    finally:
        conn.close()

    assert [r.incident_id for r in resolved] == [incident_healthy.incident_id]
    assert ledger.get(incident_boom.incident_id).state != "resolved"  # the failed one stays open, not lost


def test_a_corrupt_ledger_read_never_raises(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    path = tmp_path / "incidents.jsonl"
    path.write_text("not json at all\n", encoding="utf-8")
    ledger = IncidentLedger(path)
    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn)  # must not raise
    finally:
        conn.close()
    assert resolved == []


def test_a_future_dated_corrupt_comment_timestamp_is_ignored(tmp_path, monkeypatch):
    """Found by independent review: SQLite's dynamic typing permits a garbage/future-dated
    created_at value same as anywhere else in this schema -- a comment claiming to be from AFTER
    `now` must never count as real recovery evidence."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger, incident = _mission_silence_incident(tmp_path, "t_future_comment")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_future_comment")
        kb.add_comment(conn, "t_future_comment", "tron", "impossible future comment")
        far_future = NOW.timestamp() + 10_000_000
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_future_comment'", (far_future,))
        conn.commit()
    finally:
        conn.close()

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=NOW.timestamp() + 300)
    finally:
        conn.close()

    assert resolved == []


# ── thread_store integration: never orphan a pending Slack Q&A answer (found by independent review) ──

def test_an_incident_with_a_pending_interactivity_question_is_never_resolved(tmp_path, monkeypatch):
    """The real HIGH-severity bug found by independent review: resolving an incident out from
    under a pending Slack Q&A silently and permanently orphans the eventual answer (nothing ever
    services that thread again once the incident leaves ledger.active()). Resolution must defer,
    not lose, the incident while a question is still in flight."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from agent.medic_interactivity import IncidentThreadStore
    from dataclasses import replace

    ledger, incident = _mission_silence_incident(tmp_path, "t_pending_question")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_pending_question")
        kb.add_comment(conn, "t_pending_question", "tron", "unrelated recovery-looking comment")
        after = NOW.timestamp() + 300
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_pending_question'", (after,))
        conn.commit()
    finally:
        conn.close()

    thread_store = IncidentThreadStore(tmp_path / "incident-threads.jsonl")
    thread = thread_store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    thread_store.save(replace(thread, pending_task_id="t_specialist_worker", pending_reply_ts="101.00"))

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(
            ledger, conn, now=after + 10, thread_store=thread_store,
        )
    finally:
        conn.close()

    assert resolved == []  # deferred, not resolved
    assert ledger.get(incident.incident_id).state != "resolved"


def test_once_the_pending_question_clears_resolution_proceeds_normally(tmp_path, monkeypatch):
    """The deferred incident above must still resolve once the pending question is actually
    answered (pending_task_id cleared) -- this is a DEFER, never a permanent block."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from agent.medic_interactivity import IncidentThreadStore
    from dataclasses import replace

    ledger, incident = _mission_silence_incident(tmp_path, "t_question_cleared")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_question_cleared")
        kb.add_comment(conn, "t_question_cleared", "tron", "genuine recovery report")
        after = NOW.timestamp() + 300
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_question_cleared'", (after,))
        conn.commit()
    finally:
        conn.close()

    thread_store = IncidentThreadStore(tmp_path / "incident-threads.jsonl")
    thread_store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    # pending_task_id was never set (or has already cleared) -- the normal, resolvable case.

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(
            ledger, conn, now=after + 10, thread_store=thread_store,
        )
    finally:
        conn.close()

    assert [r.incident_id for r in resolved] == [incident.incident_id]


def test_no_thread_store_given_still_resolves_normally_backward_compatible(tmp_path, monkeypatch):
    """thread_store is optional -- a caller that never touches interactivity (e.g. every existing
    test above this one) must see unchanged behavior."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    ledger, incident = _mission_silence_incident(tmp_path, "t_no_thread_store")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_no_thread_store")
        kb.add_comment(conn, "t_no_thread_store", "tron", "recovered")
        after = NOW.timestamp() + 300
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_no_thread_store'", (after,))
        conn.commit()
    finally:
        conn.close()

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(ledger, conn, now=after + 10)  # thread_store omitted
    finally:
        conn.close()

    assert [r.incident_id for r in resolved] == [incident.incident_id]


def test_an_incident_with_no_recorded_thread_at_all_resolves_normally(tmp_path, monkeypatch):
    """A mission_silence incident whose Tier 0 alert never got a thread recorded (e.g. the home
    channel had a pre-configured thread_id -- see agent.medic_notify's own documented scope
    narrowing) must still resolve normally when it genuinely recovers."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from agent.medic_interactivity import IncidentThreadStore

    ledger, incident = _mission_silence_incident(tmp_path, "t_no_thread_recorded")
    conn = _real_conn()
    try:
        _insert_task(conn, "t_no_thread_recorded")
        kb.add_comment(conn, "t_no_thread_recorded", "tron", "recovered")
        after = NOW.timestamp() + 300
        conn.execute("UPDATE task_comments SET created_at = ? WHERE task_id = 't_no_thread_recorded'", (after,))
        conn.commit()
    finally:
        conn.close()

    thread_store = IncidentThreadStore(tmp_path / "incident-threads.jsonl")  # empty -- no record for this incident

    conn = _real_conn()
    try:
        resolved = resolve_recovered_mission_silence_incidents(
            ledger, conn, now=after + 10, thread_store=thread_store,
        )
    finally:
        conn.close()

    assert [r.incident_id for r in resolved] == [incident.incident_id]
