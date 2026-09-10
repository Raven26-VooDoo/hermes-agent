"""agent.medic_weekly_report -- MEDIC Job 2's weekly per-agent PDF report (ECO-2026-000074,
2026-09-10).

Pure aggregation/render tests use plain dicts (row.keys()/row[...] access matches both a dict and
a real sqlite3.Row). Real-I/O tests use a real SessionDB (hermes_state.SessionDB against a tmp
state.db, the same real schema bootstrap every other SessionDB caller in this codebase gets) and a
real kanban DB (HERMES_KANBAN_DB + kb.init_db(), the established real-DB pattern used throughout
this codebase's own kanban test suite).
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from agent.medic_weekly_report import (
    AgentWeeklySummary,
    WeeklyReportResult,
    build_weekly_report,
    collect_weekly_summaries,
    render_weekly_pdf_spec,
    run_weekly_report_job,
)

NOW = datetime(2026, 9, 13, 22, 0, tzinfo=timezone.utc)  # a real Sunday


def _session_row(*, profile_name="tron", actual_cost_usd=None, estimated_cost_usd=None, tool_names=None):
    return {
        "profile_name": profile_name, "actual_cost_usd": actual_cost_usd,
        "estimated_cost_usd": estimated_cost_usd,
        "tool_names": json.dumps(tool_names) if tool_names is not None else None,
    }


def _task_row(*, assignee="tron", status="done", block_kind=None, last_failure_error=None):
    return {
        "assignee": assignee, "status": status, "block_kind": block_kind,
        "last_failure_error": last_failure_error,
    }


# ── collect_weekly_summaries: pure aggregation ──

def test_a_single_agents_sessions_and_tasks_aggregate_into_one_summary():
    sessions = [
        _session_row(profile_name="tron", actual_cost_usd=1.25, tool_names=["terminal", "web_search"]),
        _session_row(profile_name="tron", actual_cost_usd=0.75, tool_names=["terminal"]),
    ]
    tasks = [
        _task_row(assignee="tron", status="done"),
        _task_row(assignee="tron", status="blocked", block_kind="needs_input"),
        _task_row(assignee="tron", status="running"),
    ]
    summaries = collect_weekly_summaries(sessions, tasks)
    assert summaries == [AgentWeeklySummary(
        profile="tron", session_count=2, total_cost_usd=2.0, estimated_cost_session_count=0,
        tools_used=("terminal", "web_search"), tasks_done=1, tasks_blocked=1, tasks_still_open=1,
        failure_reasons=("needs_input",),
    )]


def test_multiple_agents_are_kept_separate_and_sorted_by_profile():
    sessions = [_session_row(profile_name="zzz"), _session_row(profile_name="aaa")]
    summaries = collect_weekly_summaries(sessions, [])
    assert [s.profile for s in summaries] == ["aaa", "zzz"]


def test_a_missing_profile_name_falls_back_to_unknown_session_never_dropped():
    sessions = [_session_row(profile_name=None)]
    summaries = collect_weekly_summaries(sessions, [])
    assert summaries[0].profile == "unknown-session"
    assert summaries[0].session_count == 1


def test_a_missing_assignee_falls_back_to_unknown_task_never_dropped():
    tasks = [_task_row(assignee=None, status="done")]
    summaries = collect_weekly_summaries([], tasks)
    assert summaries[0].profile == "unknown-task"
    assert summaries[0].tasks_done == 1


def test_a_profile_less_session_and_an_unassigned_task_are_never_merged():
    """Found by independent review: a shared 'unknown' fallback silently merged a profile-less
    session with an unassigned kanban task (a real, reachable case -- create_task's own assignee
    defaults to None for unclaimed backlog) into ONE row that read as a single agent's summary
    but was actually two unrelated pieces of orphaned data."""
    sessions = [_session_row(profile_name=None, actual_cost_usd=5.0)]
    tasks = [_task_row(assignee=None, status="done")]
    summaries = collect_weekly_summaries(sessions, tasks)
    profiles = {s.profile: s for s in summaries}
    assert set(profiles) == {"unknown-session", "unknown-task"}
    assert profiles["unknown-session"].tasks_done == 0
    assert profiles["unknown-task"].total_cost_usd == 0.0


def test_a_profile_with_only_task_activity_and_no_sessions_still_gets_a_real_row():
    tasks = [_task_row(assignee="tron", status="done")]
    summaries = collect_weekly_summaries([], tasks)
    assert summaries == [AgentWeeklySummary(
        profile="tron", session_count=0, total_cost_usd=0.0, estimated_cost_session_count=0,
        tasks_done=1,
    )]


def test_a_review_status_task_counts_as_done_not_still_open():
    """Found by independent review: this module's own docstring claimed to reuse
    agent.medic_interactivity's _WORKER_DONE_STATUSES (which treats "review" as worker-finished),
    but originally defined its own, different {"done"}-only set -- a task in review was
    undercounted as "still open" instead of contributing to the report's core "tasks done"
    metric. Now a genuine import of the same real constant, not a re-derived copy."""
    tasks = [_task_row(assignee="tron", status="review")]
    summaries = collect_weekly_summaries([], tasks)
    assert summaries[0].tasks_done == 1
    assert summaries[0].tasks_still_open == 0


def test_an_archived_task_contributes_to_no_bucket():
    tasks = [_task_row(assignee="tron", status="archived")]
    summaries = collect_weekly_summaries([], tasks)
    assert summaries[0].tasks_done == 0
    assert summaries[0].tasks_blocked == 0
    assert summaries[0].tasks_still_open == 0


def test_cost_prefers_actual_over_estimated_and_tracks_which_were_estimated():
    sessions = [
        _session_row(profile_name="tron", actual_cost_usd=1.0),  # real
        _session_row(profile_name="tron", actual_cost_usd=None, estimated_cost_usd=0.5),  # estimate-only
        _session_row(profile_name="tron", actual_cost_usd=None, estimated_cost_usd=None),  # neither -> 0
    ]
    summaries = collect_weekly_summaries(sessions, [])
    assert summaries[0].total_cost_usd == 1.5
    assert summaries[0].estimated_cost_session_count == 1
    assert summaries[0].session_count == 3


def test_a_non_numeric_cost_value_never_crashes_and_contributes_zero():
    sessions = [_session_row(profile_name="tron", actual_cost_usd="not-a-number")]
    summaries = collect_weekly_summaries(sessions, [])  # must not raise
    assert summaries[0].total_cost_usd == 0.0


def test_malformed_tool_names_json_never_crashes():
    sessions = [{"profile_name": "tron", "actual_cost_usd": None, "estimated_cost_usd": None,
                 "tool_names": "not valid json{"}]
    summaries = collect_weekly_summaries(sessions, [])  # must not raise
    assert summaries[0].tools_used == ()


def test_tools_used_is_deduped_and_sorted_across_sessions():
    sessions = [
        _session_row(profile_name="tron", tool_names=["web_search", "terminal"]),
        _session_row(profile_name="tron", tool_names=["terminal", "clarify"]),
    ]
    summaries = collect_weekly_summaries(sessions, [])
    assert summaries[0].tools_used == ("clarify", "terminal", "web_search")


def test_failure_error_text_is_bounded_never_an_unbounded_blob():
    tasks = [_task_row(assignee="tron", status="blocked", last_failure_error="x" * 5000)]
    summaries = collect_weekly_summaries([], tasks)
    assert len(summaries[0].failure_reasons[0]) <= 200


def test_multiple_reasons_for_the_same_agent_are_deduped():
    tasks = [
        _task_row(assignee="tron", status="blocked", block_kind="needs_input"),
        _task_row(assignee="tron", status="blocked", block_kind="needs_input"),
    ]
    summaries = collect_weekly_summaries([], tasks)
    assert summaries[0].failure_reasons == ("needs_input",)


# ── render_weekly_pdf_spec: pure ──

def test_spec_has_a_title_and_date_range():
    spec = render_weekly_pdf_spec([], window_start=NOW - timedelta(days=7), window_end=NOW)
    assert spec["title"] == "MEDIC Weekly Report"
    text = " ".join(e.get("text", "") for e in spec["elements"] if e["type"] in ("heading", "paragraph"))
    assert "2026-09-06" in text
    assert "2026-09-13" in text


def test_spec_with_no_summaries_says_so_plainly():
    spec = render_weekly_pdf_spec([], window_start=NOW - timedelta(days=7), window_end=NOW)
    text = " ".join(e.get("text", "") for e in spec["elements"] if e["type"] == "paragraph")
    assert "no agent activity" in text.lower()


def test_spec_includes_a_heading_and_table_per_agent():
    summaries = collect_weekly_summaries(
        [_session_row(profile_name="tron", actual_cost_usd=1.0)],
        [_task_row(assignee="tron", status="done")],
    )
    spec = render_weekly_pdf_spec(summaries, window_start=NOW - timedelta(days=7), window_end=NOW)
    headings = [e["text"] for e in spec["elements"] if e["type"] == "heading"]
    assert "tron" in headings
    tables = [e for e in spec["elements"] if e["type"] == "table"]
    assert len(tables) == 1
    assert any(row[0] == "Cost" and "1.0000" in row[1] for row in tables[0]["rows"])


def test_spec_notes_when_cost_is_estimated_not_actual():
    summaries = collect_weekly_summaries(
        [_session_row(profile_name="tron", actual_cost_usd=None, estimated_cost_usd=1.0)], [],
    )
    spec = render_weekly_pdf_spec(summaries, window_start=NOW - timedelta(days=7), window_end=NOW)
    table = next(e for e in spec["elements"] if e["type"] == "table")
    cost_row = next(row for row in table["rows"] if row[0] == "Cost")
    assert "estimated" in cost_row[1].lower()


def test_spec_includes_failure_reasons_paragraph_when_present():
    summaries = collect_weekly_summaries([], [_task_row(assignee="tron", status="blocked", block_kind="dependency")])
    spec = render_weekly_pdf_spec(summaries, window_start=NOW - timedelta(days=7), window_end=NOW)
    paragraphs = [e["text"] for e in spec["elements"] if e["type"] == "paragraph"]
    assert any("dependency" in p for p in paragraphs)


# ── build_weekly_report: real I/O ──

def _real_session_db(tmp_path):
    from hermes_state import SessionDB
    db = SessionDB(db_path=tmp_path / "state.db")
    return db


def _insert_session(
    db, *, session_id, profile_name, started_at, last_activity_at=None,
    actual_cost_usd=None, estimated_cost_usd=None, tool_names=None,
):
    """``last_activity_at`` defaults to ``started_at`` -- the real weekly-report query windows on
    ``last_activity_at``, not ``started_at`` (see agent.medic_weekly_report's own
    ``_SESSION_WINDOW_SQL`` comment for why), so a test that wants to simulate a real
    long-lived/"forever-chat" session (last touched well after it started) must pass this
    explicitly."""
    db._conn.execute(
        "INSERT INTO sessions (id, source, profile_name, started_at, last_activity_at, "
        "actual_cost_usd, estimated_cost_usd, tool_names) VALUES (?, 'test', ?, ?, ?, ?, ?, ?)",
        (session_id, profile_name, started_at, last_activity_at if last_activity_at is not None else started_at,
         actual_cost_usd, estimated_cost_usd, json.dumps(tool_names) if tool_names is not None else None),
    )
    db._conn.commit()


def _real_kanban_board(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb
    db_path = tmp_path / "kanban.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    return db_path


def test_build_weekly_report_none_when_vault_unreachable(tmp_path, monkeypatch):
    _real_kanban_board(tmp_path, monkeypatch)
    session_db = _real_session_db(tmp_path)
    result = build_weekly_report(
        now=NOW, vault_root=tmp_path / "does-not-exist", session_db=session_db,
    )
    assert result is None


def test_build_weekly_report_files_real_json_spec_with_real_data(tmp_path, monkeypatch):
    _real_kanban_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        kb.create_task(conn, title="t1", body="b", assignee="tron")

    session_db = _real_session_db(tmp_path)
    _insert_session(
        session_db, session_id="s1", profile_name="tron",
        started_at=(NOW - timedelta(days=1)).timestamp(), actual_cost_usd=2.5, tool_names=["terminal"],
    )
    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    assert result is not None
    assert result.json_path.exists()
    assert result.json_path.parent == vault / "03 Areas" / "MEDIC Responses" / "_weekly"
    spec = json.loads(result.json_path.read_text(encoding="utf-8"))
    text = json.dumps(spec)
    assert "tron" in text
    assert "2.5" in text


def test_sessions_outside_the_window_are_excluded(tmp_path, monkeypatch):
    _real_kanban_board(tmp_path, monkeypatch)
    session_db = _real_session_db(tmp_path)
    _insert_session(
        session_db, session_id="s-old", profile_name="tron",
        started_at=(NOW - timedelta(days=30)).timestamp(), actual_cost_usd=99.0,
    )
    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    spec = json.loads(result.json_path.read_text(encoding="utf-8"))
    assert "99.0" not in json.dumps(spec)
    assert "no agent activity" in json.dumps(spec).lower()


def test_a_long_lived_forever_chat_session_touched_this_week_is_still_included(tmp_path, monkeypatch):
    """Found by independent review: this codebase's own 'forever-chat' sessions (Bot Mode's
    canonical chat, per hermes_state.py's own comments) have a started_at fixed at creation but
    keep accruing real cost/tool-use for months -- windowing on started_at alone would silently
    drop such a session from every week's report after its first."""
    _real_kanban_board(tmp_path, monkeypatch)
    session_db = _real_session_db(tmp_path)
    _insert_session(
        session_db, session_id="s-forever", profile_name="tron",
        started_at=(NOW - timedelta(days=90)).timestamp(),  # started long before this window
        last_activity_at=(NOW - timedelta(days=1)).timestamp(),  # but touched THIS week
        actual_cost_usd=42.0,
    )
    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    spec = json.loads(result.json_path.read_text(encoding="utf-8"))
    assert "tron" in json.dumps(spec)
    assert "42.0" in json.dumps(spec)


def test_a_kanban_query_failure_does_not_prevent_the_session_side_from_filing(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "does-not-exist-dir" / "no.db"))

    def _boom(*a, **k):
        raise RuntimeError("kanban unreachable")
    import agent.medic_weekly_report as mwr
    monkeypatch.setattr(mwr, "_query_task_rows", _boom)

    session_db = _real_session_db(tmp_path)
    _insert_session(
        session_db, session_id="s1", profile_name="tron",
        started_at=(NOW - timedelta(days=1)).timestamp(), actual_cost_usd=1.0,
    )
    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)  # must not raise

    assert result is not None
    assert "tron" in result.json_path.read_text(encoding="utf-8")


def test_a_session_query_failure_does_not_prevent_the_kanban_side_from_filing(tmp_path, monkeypatch):
    _real_kanban_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        kb.create_task(conn, title="t1", body="b", assignee="tron")

    class _BoomSessionDB:
        def _read_all(self, *a, **k):
            raise RuntimeError("sessions unreachable")

    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=_BoomSessionDB())  # must not raise

    assert result is not None
    assert "tron" in result.json_path.read_text(encoding="utf-8")


def test_a_chronically_blocked_task_from_before_the_window_is_still_surfaced(tmp_path, monkeypatch):
    """Found by independent review: a task blocked since well before this window, neither
    created nor completed within it, never appeared under the original created_at/completed_at-
    only query -- a task stuck for a month would never show as "blocked" in any week's report
    after its creation week, working directly against this report's own stated purpose."""
    _real_kanban_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="stuck", body="b", assignee="tron")
        kb.block_task(conn, task_id, reason="waiting on a dependency", kind="dependency")
        old_epoch = int((NOW - timedelta(days=60)).timestamp())
        conn.execute("UPDATE tasks SET created_at = ? WHERE id = ?", (old_epoch, task_id))
        conn.commit()

    session_db = _real_session_db(tmp_path)
    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    spec = json.loads(result.json_path.read_text(encoding="utf-8"))
    text = json.dumps(spec)
    assert "tron" in text
    assert "dependency" in text


def test_a_real_pdf_is_actually_rendered_when_reportlab_is_available(tmp_path, monkeypatch):
    """The genuine, non-simulated check -- build a real PDF and confirm real PDF bytes come out,
    not just that no exception was raised."""
    pytest.importorskip("reportlab")
    _real_kanban_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        kb.create_task(conn, title="t1", body="b", assignee="tron")

    session_db = _real_session_db(tmp_path)
    _insert_session(
        session_db, session_id="s1", profile_name="tron",
        started_at=(NOW - timedelta(days=1)).timestamp(), actual_cost_usd=1.0,
    )
    vault = tmp_path / "vault"
    vault.mkdir()

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    assert result.pdf_path is not None
    assert result.pdf_error is None
    assert result.pdf_path.exists()
    assert result.pdf_path.read_bytes().startswith(b"%PDF")  # a genuine, real PDF file


def test_pdf_render_failure_still_returns_the_filed_json_path(tmp_path, monkeypatch):
    _real_kanban_board(tmp_path, monkeypatch)
    session_db = _real_session_db(tmp_path)
    vault = tmp_path / "vault"
    vault.mkdir()

    def _boom():
        raise RuntimeError("pdf_create blew up")
    import agent.medic_weekly_report as mwr
    monkeypatch.setattr(mwr, "_load_build_pdf", _boom)

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    assert result is not None
    assert result.pdf_path is None
    assert result.pdf_error is not None
    assert result.json_path.exists()  # the real data survives even though rendering failed


def test_missing_reportlab_gives_an_actionable_error_message(tmp_path, monkeypatch):
    """Found by independent review: the REAL pdf_create.py's own build_pdf() catches ImportError
    INTERNALLY and returns 2 -- it never actually raises ModuleNotFoundError out to this caller.
    The original version of this test monkeypatched _load_build_pdf to raise directly, which
    exercised a real but DIFFERENT code path (see the sibling test below) and never caught that
    the "actionable" message was dead code against the real, reachable failure it was written
    for. This test now reproduces the REAL interaction: a fake build_pdf that returns 2, exactly
    like the genuine pdf_create.py does when reportlab is missing."""
    _real_kanban_board(tmp_path, monkeypatch)
    session_db = _real_session_db(tmp_path)
    vault = tmp_path / "vault"
    vault.mkdir()

    import agent.medic_weekly_report as mwr
    monkeypatch.setattr(mwr, "_load_build_pdf", lambda: (lambda spec, out_path: 2))

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    assert result.pdf_path is None
    assert "pip install reportlab" in result.pdf_error or "uv pip install reportlab" in result.pdf_error


def test_load_build_pdf_itself_failing_is_reported_distinctly(tmp_path, monkeypatch):
    """A genuinely different case from the one above: _load_build_pdf() itself failing (e.g. the
    pdf_create.py skill file moved/missing), not reportlab being unavailable inside a
    successfully-loaded build_pdf()."""
    _real_kanban_board(tmp_path, monkeypatch)
    session_db = _real_session_db(tmp_path)
    vault = tmp_path / "vault"
    vault.mkdir()

    def _boom():
        raise ModuleNotFoundError("No module named 'reportlab'")
    import agent.medic_weekly_report as mwr
    monkeypatch.setattr(mwr, "_load_build_pdf", _boom)

    result = build_weekly_report(now=NOW, vault_root=vault, session_db=session_db)

    assert result.pdf_path is None
    assert "could not load the pdf_create skill module" in result.pdf_error


# ── run_weekly_report_job: the cron entry point ──

def test_run_weekly_report_job_never_raises_and_reports_success(tmp_path, monkeypatch):
    _real_kanban_board(tmp_path, monkeypatch)

    import agent.medic_weekly_report as mwr
    fake_result = WeeklyReportResult(json_path=tmp_path / "r.json", pdf_path=tmp_path / "r.pdf")
    monkeypatch.setattr(mwr, "build_weekly_report", lambda: fake_result)

    text = run_weekly_report_job()
    assert "filed" in text
    assert "r.pdf" in text


def test_run_weekly_report_job_never_raises_on_a_total_failure(monkeypatch):
    import agent.medic_weekly_report as mwr

    def _boom():
        raise RuntimeError("everything is broken")
    monkeypatch.setattr(mwr, "build_weekly_report", _boom)

    text = run_weekly_report_job()  # must not raise
    assert "FAILED" in text


def test_run_weekly_report_job_reports_vault_unreachable_honestly(monkeypatch):
    import agent.medic_weekly_report as mwr
    monkeypatch.setattr(mwr, "build_weekly_report", lambda: None)

    text = run_weekly_report_job()
    assert "not reachable" in text
