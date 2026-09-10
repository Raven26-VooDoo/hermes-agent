"""MEDIC's top-level heartbeat check (gateway.medic_watcher), ECO-2026-000074 rebuild 2026-09-09.

Pure read against sessions.last_activity_at -- no new heartbeat writer exists or is needed (see
plan doc correction). Real schema, real sqlite3, not a mocked query interface.
"""
from __future__ import annotations

import sqlite3

from gateway.medic_watcher import check_top_level_heartbeats


def _db(rows):
    """rows: list of (id, parent_session_id, ended_at, last_activity_at)."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE sessions(id TEXT PRIMARY KEY, parent_session_id TEXT, ended_at REAL, last_activity_at REAL)"
    )
    conn.executemany("INSERT INTO sessions VALUES (?, ?, ?, ?)", rows)
    conn.commit()
    return conn


def test_fresh_top_level_session_is_not_stale():
    conn = _db([("top1", None, None, 1000.0)])
    pulses = check_top_level_heartbeats(conn, now=1010.0)
    assert len(pulses) == 1
    assert pulses[0].session_id == "top1"
    assert pulses[0].seconds_since_activity == 10.0
    assert pulses[0].stale is False


def test_long_healthy_run_never_false_triggers_no_matter_how_long_it_runs():
    """Decision 2, made concrete: as long as activity keeps landing, elapsed
    time alone is never a 911 -- an overnight, multi-hour build with a live
    pulse must never look stale."""
    session_started_at = 1000.0
    ten_hours_later = session_started_at + 10 * 3600
    # last_activity_at reflects a touch 5 seconds ago -- the session has been
    # running (and heartbeating) for 10 hours straight, not idle since start.
    conn = _db([("top1", None, None, ten_hours_later)])
    pulses = check_top_level_heartbeats(conn, now=ten_hours_later + 5)
    assert pulses[0].seconds_since_activity == 5.0
    assert pulses[0].stale is False


def test_stale_session_flagged_past_threshold():
    conn = _db([("top1", None, None, 1000.0)])
    pulses = check_top_level_heartbeats(conn, now=1000.0 + 301, stale_after_seconds=300.0)
    assert pulses[0].stale is True
    assert pulses[0].seconds_since_activity == 301.0


def test_boundary_exactly_at_threshold_is_stale_not_off_by_one():
    conn = _db([("top1", None, None, 1000.0)])
    pulses = check_top_level_heartbeats(conn, now=1300.0, stale_after_seconds=300.0)
    assert pulses[0].stale is True  # >= threshold, matching independent_detector's own >= convention


def test_delegated_child_sessions_are_excluded():
    """A child's own staleness is already covered by tools/delegate_tool_child_run.py's
    heartbeat -- MEDIC's top-level check must never re-derive it."""
    conn = _db([
        ("top1", None, None, 1000.0),
        ("child1", "top1", None, 500.0),  # would be "stale" if wrongly included
    ])
    pulses = check_top_level_heartbeats(conn, now=1000.0)
    assert [p.session_id for p in pulses] == ["top1"]


def test_ended_sessions_are_excluded():
    conn = _db([
        ("top1", None, None, 1000.0),
        ("top2-done", None, 999.0, 500.0),
    ])
    pulses = check_top_level_heartbeats(conn, now=1000.0)
    assert [p.session_id for p in pulses] == ["top1"]


def test_never_touched_session_is_not_stale():
    """A brand-new session that hasn't had its first activity touch yet must
    not false-trigger on session-start timing alone."""
    conn = _db([("brand-new", None, None, None)])
    pulses = check_top_level_heartbeats(conn, now=1000000.0)
    assert pulses[0].stale is False
    assert pulses[0].last_activity_at is None
    assert pulses[0].seconds_since_activity is None


def test_corrupt_last_activity_at_does_not_poison_the_whole_sweep():
    """Found by independent review, real adversarial input: SQLite's dynamic
    typing permits a non-numeric value in a REAL column. Before the fix, one
    corrupt row raised ValueError and killed every OTHER session's pulse in
    the same sweep -- not just the corrupt one."""
    conn = _db([
        ("healthy", None, None, 990.0),
        ("corrupt", None, None, "not-a-number"),
    ])
    pulses = check_top_level_heartbeats(conn, now=1000.0)
    by_id = {p.session_id: p for p in pulses}
    assert by_id["healthy"].seconds_since_activity == 10.0
    assert by_id["healthy"].stale is False
    # Corrupt row: can't prove liveness either way -- same conservative
    # treatment as a never-touched session, never defaults to stale=True
    # (that would false-trigger a 911 for a data problem, not heartbeat loss).
    assert by_id["corrupt"].stale is False
    assert by_id["corrupt"].last_activity_at is None
    assert by_id["corrupt"].seconds_since_activity is None


def test_typeerror_row_does_not_poison_the_sweep_either():
    """Found by second-pass independent review: the existing corrupt-row
    test only exercised the ValueError case (a non-numeric string).
    float() raises a *different* exception class, TypeError, for a
    non-string, non-numeric value (e.g. a list/dict) -- confirmed real
    sqlite3 parameter binding actually rejects such values outright with
    ProgrammingError, so this can't be reproduced through a real DB write;
    a minimal stub standing in for the session_db exercises the same
    float(last_activity_at) code path directly instead."""
    class _FakeCursor:
        def fetchall(self_inner):
            return [("healthy", 990.0), ("typeerror-row", [1, 2, 3])]

    class _FakeSessionDB:
        def execute(self_inner, _sql):
            return _FakeCursor()

    pulses = check_top_level_heartbeats(_FakeSessionDB(), now=1000.0)
    by_id = {p.session_id: p for p in pulses}
    assert by_id["healthy"].seconds_since_activity == 10.0
    assert by_id["typeerror-row"].stale is False
    assert by_id["typeerror-row"].last_activity_at is None


def test_multiple_sessions_sorted_worst_first():
    conn = _db([
        ("fresh", None, None, 990.0),
        ("stalest", None, None, 100.0),
        ("medium", None, None, 500.0),
        ("never-touched", None, None, None),
    ])
    pulses = check_top_level_heartbeats(conn, now=1000.0)
    assert [p.session_id for p in pulses] == ["stalest", "medium", "fresh", "never-touched"]
