"""MEDIC's top-level heartbeat check (gateway.medic_watcher), ECO-2026-000074 rebuild 2026-09-09.

Pure read against sessions.last_activity_at, gated on an active session_turn_leases row -- no new
heartbeat writer exists or is needed (see plan doc correction). Real schema, real sqlite3, not a
mocked query interface.
"""
from __future__ import annotations

import sqlite3

from gateway.medic_watcher import check_mission_silence, check_top_level_heartbeats

_HUGE_EXPIRY = 10**12  # far future -- "this session currently holds an active lease" in tests
                       # that aren't specifically exercising lease expiry/absence themselves.


def _db(rows, *, leased_ids=None):
    """rows: list of (id, parent_session_id, ended_at, last_activity_at).

    ``leased_ids``: session ids that hold an active, far-future-expiring lease. Defaults to every
    row's id -- most tests here are about the staleness math, not the lease gate itself, and
    should behave exactly as before that gate was added; tests of the gate itself pass a smaller
    or empty set explicitly.
    """
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE sessions(id TEXT PRIMARY KEY, parent_session_id TEXT, ended_at REAL, last_activity_at REAL)"
    )
    conn.execute(
        "CREATE TABLE session_turn_leases(conversation_id TEXT PRIMARY KEY, holder TEXT, "
        "acquired_at REAL, expires_at REAL)"
    )
    conn.executemany("INSERT INTO sessions VALUES (?, ?, ?, ?)", rows)
    for sid in (leased_ids if leased_ids is not None else [r[0] for r in rows]):
        conn.execute(
            "INSERT INTO session_turn_leases VALUES (?, 'test-holder', 0, ?)", (sid, _HUGE_EXPIRY)
        )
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
        def execute(self_inner, _sql, _params=()):
            return _FakeCursor()

    pulses = check_top_level_heartbeats(_FakeSessionDB(), now=1000.0)
    by_id = {p.session_id: p for p in pulses}
    assert by_id["healthy"].seconds_since_activity == 10.0
    assert by_id["typeerror-row"].stale is False
    assert by_id["typeerror-row"].last_activity_at is None


def test_session_with_no_active_lease_is_never_stale_no_matter_how_idle():
    """The actual bug found live: last_activity_at only ever updates DURING
    an active turn, so it freezes the moment a turn ends and just holds
    that value while a session correctly sits idle waiting for the next
    human message -- for hours, potentially days. Without gating on an
    active lease, this session would eventually look "stale" purely for
    being a normal chat between messages, which is not a 911."""
    conn = _db([("idle-between-messages", None, None, 1000.0)], leased_ids=[])
    pulses = check_top_level_heartbeats(conn, now=1000.0 + 10 * 3600)  # 10 hours of normal idle
    assert pulses == []  # not reported at all -- nothing is expected to be heartbeating right now


def test_expired_lease_is_still_a_stale_candidate_not_excluded():
    """Found by independent review, a real regression in the first version
    of this fix: filtering on expires_at > now made a CRASHED process
    permanently invisible -- its lease row is left behind, expired, forever
    (DurableTurnLease.stop_refresher's own docstring: an expired-but-present
    row IS the system's signal that stale-turn cleanup should reclaim it,
    not evidence nothing is wrong). A lease row's mere presence -- expired
    or not -- means a turn was in flight; only its own absence (a clean
    release) means "nothing expected to heartbeat." This is the single
    worst case (full process death) and must not be the one case this
    check can never see."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE sessions(id TEXT PRIMARY KEY, parent_session_id TEXT, ended_at REAL, last_activity_at REAL)"
    )
    conn.execute(
        "CREATE TABLE session_turn_leases(conversation_id TEXT PRIMARY KEY, holder TEXT, "
        "acquired_at REAL, expires_at REAL)"
    )
    conn.execute("INSERT INTO sessions VALUES ('crashed', NULL, NULL, 1000.0)")
    conn.execute("INSERT INTO session_turn_leases VALUES ('crashed', 'holder', 900.0, 1200.0)")  # expired by 'now'
    conn.commit()
    pulses = check_top_level_heartbeats(conn, now=2000.0, stale_after_seconds=300.0)
    assert len(pulses) == 1
    assert pulses[0].session_id == "crashed"
    assert pulses[0].stale is True


def test_actively_leased_session_is_still_correctly_evaluated_for_staleness():
    """The gate must not swallow real stale-with-an-active-turn cases -- a
    turn genuinely holding its lease but not making progress is exactly
    what this check exists to catch."""
    conn = _db([("stuck-mid-turn", None, None, 1000.0)], leased_ids=["stuck-mid-turn"])
    pulses = check_top_level_heartbeats(conn, now=1000.0 + 301, stale_after_seconds=300.0)
    assert len(pulses) == 1
    assert pulses[0].stale is True


def test_multiple_sessions_sorted_worst_first():
    conn = _db([
        ("fresh", None, None, 990.0),
        ("stalest", None, None, 100.0),
        ("medium", None, None, 500.0),
        ("never-touched", None, None, None),
    ])
    pulses = check_top_level_heartbeats(conn, now=1000.0)
    assert [p.session_id for p in pulses] == ["stalest", "medium", "fresh", "never-touched"]


# ── check_mission_silence: the actual primary target (VooDoo direct, 2026-09-09) ──
# Not "is the process alive" (supervision layer) and not "did this turn stall" (turn-liveness
# watchdog) -- "has anyone actually reported anything on this active mission in a reasonable
# window." Real kanban schema, real sqlite3.

def _kanban_db(tasks, comments=()):
    """tasks: list of (id, assignee, status, started_at).
    comments: list of (task_id, created_at)."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE tasks(id TEXT PRIMARY KEY, assignee TEXT, status TEXT, started_at REAL)"
    )
    conn.execute(
        "CREATE TABLE task_comments(id INTEGER PRIMARY KEY, task_id TEXT, created_at REAL)"
    )
    conn.executemany("INSERT INTO tasks VALUES (?, ?, ?, ?)", tasks)
    conn.executemany("INSERT INTO task_comments(task_id, created_at) VALUES (?, ?)", comments)
    conn.commit()
    return conn


def test_task_with_recent_comment_is_not_silent_even_if_started_long_ago():
    conn = _kanban_db(
        [("t1", "megamind", "running", 1000.0)],
        comments=[("t1", 3500.0)],  # a report came in recently
    )
    pulses = check_mission_silence(conn, now=3600.0, silence_after_seconds=1800.0)
    assert len(pulses) == 1
    assert pulses[0].last_reported_at == 3500.0
    assert pulses[0].seconds_since_report == 100.0
    assert pulses[0].silent is False


def test_task_with_no_comments_ever_is_judged_from_its_own_start_time():
    conn = _kanban_db([("t1", "megamind", "running", 1000.0)])
    pulses = check_mission_silence(conn, now=1000.0 + 1900, silence_after_seconds=1800.0)
    assert pulses[0].last_reported_at == 1000.0
    assert pulses[0].silent is True


def test_this_is_the_exact_recurring_failure_hours_of_silence_on_delegated_work():
    """VooDoo's own description, made concrete: a task delegated to a
    director, something goes wrong, and it sits for HOURS with zero report
    until asked. Must be flagged as silent."""
    conn = _kanban_db([("t1", "tron", "blocked", 1000.0)])
    three_hours_later = 1000.0 + 3 * 3600
    pulses = check_mission_silence(conn, now=three_hours_later, silence_after_seconds=1800.0)
    assert pulses[0].silent is True
    assert pulses[0].seconds_since_report == 3 * 3600


def test_done_and_review_tasks_are_not_watched_for_silence():
    """A finished task going quiet is not a failure mode -- it finished."""
    conn = _kanban_db([
        ("done1", "megamind", "done", 1000.0),
        ("review1", "megamind", "review", 1000.0),
    ])
    pulses = check_mission_silence(conn, now=1000.0 + 999999)
    assert pulses == []


def test_only_the_most_recent_comment_counts_not_the_first():
    conn = _kanban_db(
        [("t1", "megamind", "running", 1000.0)],
        comments=[("t1", 1100.0), ("t1", 1900.0), ("t1", 1500.0)],  # out of order on purpose
    )
    pulses = check_mission_silence(conn, now=2000.0, silence_after_seconds=1800.0)
    assert pulses[0].last_reported_at == 1900.0
    assert pulses[0].seconds_since_report == 100.0
    assert pulses[0].silent is False


def test_corrupt_started_at_does_not_poison_the_sweep():
    conn = _kanban_db([
        ("healthy", "megamind", "running", 1000.0),
        ("corrupt", "megamind", "running", "not-a-number"),
    ])
    pulses = check_mission_silence(conn, now=1000.0 + 1900, silence_after_seconds=1800.0)
    by_id = {p.task_id: p for p in pulses}
    assert by_id["healthy"].silent is True
    assert by_id["corrupt"].silent is False
    assert by_id["corrupt"].last_reported_at is None


def test_corrupt_started_at_does_not_discard_a_perfectly_good_comment_timestamp():
    """The actual bug found by independent review: converting started_at and
    last_comment_at in one list comprehension meant ONE corrupt column threw
    away the OTHER column's perfectly valid value too. Reproduced exactly:
    a blocked task with corrupt started_at but one real, old comment must
    still correctly report 5 hours of real silence -- not silently swallow
    it because an unrelated column also happened to be bad."""
    conn = _kanban_db(
        [("t1", "tron", "blocked", "not-a-number")],
        comments=[("t1", 1000.0)],
    )
    five_hours_later = 1000.0 + 5 * 3600
    pulses = check_mission_silence(conn, now=five_hours_later, silence_after_seconds=1800.0)
    assert pulses[0].last_reported_at == 1000.0
    assert pulses[0].seconds_since_report == 5 * 3600
    assert pulses[0].silent is True


def test_multiple_tasks_sorted_worst_first():
    conn = _kanban_db([
        ("fresh", "a", "running", 1000.0),
        ("worst", "b", "blocked", 100.0),
        ("medium", "c", "running", 500.0),
    ])
    pulses = check_mission_silence(conn, now=1000.0, silence_after_seconds=1800.0)
    assert [p.task_id for p in pulses] == ["worst", "medium", "fresh"]
