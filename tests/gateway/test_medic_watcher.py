"""MEDIC's top-level heartbeat check (gateway.medic_watcher), ECO-2026-000074 rebuild 2026-09-09.

Pure read against sessions.last_activity_at, gated on an active session_turn_leases row -- no new
heartbeat writer exists or is needed (see plan doc correction). Real schema, real sqlite3, not a
mocked query interface.
"""
from __future__ import annotations

import sqlite3

from agent.medic_incidents import IncidentLedger
from agent.medic_pulse import DEFAULT_MISSED_CYCLES_THRESHOLD
from agent.medic_signals import record_tool_guardrail_halt
from gateway.medic_watcher import (
    check_mission_silence,
    check_top_level_heartbeats,
    initial_watcher_state,
    run_watcher_tick,
)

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

def _kanban_db(tasks, comments=(), runs=()):
    """tasks: list of (id, assignee, status, started_at), (id, assignee, status, started_at,
    created_by), or (id, assignee, status, started_at, created_by, current_run_id) -- created_by
    defaults to NULL (not MEDIC) when omitted, matching the real kanban schema's own nullable
    created_by column. current_run_id defaults to a real, non-NULL fake run id (1) when the task's
    status is 'running' and NULL otherwise -- matching real kanban data (a genuine active worker
    has a current run pointer; a blocked/done/other task normally does not) and preserving every
    EXISTING test's own real intent (a 'running' task is a genuine active worker unless a test
    explicitly says otherwise via the 6-tuple form -- see t_b95821c1's own "status running but
    current_run_id NULL must fail closed" contract, tested explicitly below, not by this default).
    comments: list of (task_id, created_at).
    runs: list of (task_id, started_at) -- real task_runs rows (a new one per claim/re-claim in
    the real schema); empty by default, matching every EXISTING test's real intent (no re-claim
    history), in which case check_mission_silence's own COALESCE falls back to tasks.started_at
    exactly as before this fix -- these tests need no changes."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE tasks(id TEXT PRIMARY KEY, assignee TEXT, status TEXT, started_at REAL, "
        "created_by TEXT, current_run_id INTEGER)"
    )
    conn.execute(
        "CREATE TABLE task_comments(id INTEGER PRIMARY KEY, task_id TEXT, created_at REAL)"
    )
    conn.execute(
        "CREATE TABLE task_runs(id INTEGER PRIMARY KEY, task_id TEXT, started_at REAL)"
    )

    def _normalize(t):
        if len(t) == 6:
            return t
        if len(t) == 5:
            return (*t, 1 if t[2] == "running" else None)
        return (*t, None, 1 if t[2] == "running" else None)

    normalized = [_normalize(t) for t in tasks]
    conn.executemany("INSERT INTO tasks VALUES (?, ?, ?, ?, ?, ?)", normalized)
    conn.executemany("INSERT INTO task_comments(task_id, created_at) VALUES (?, ?)", comments)
    conn.executemany("INSERT INTO task_runs(task_id, started_at) VALUES (?, ?)", runs)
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


# ── is_active_worker classification (t_b95821c1, ULTRON design decision, found live on this
# install: real blocked/no-current-run tasks -- t_254c44e8, t_6a3bfc75, t_9b70b742 -- were
# misrouted as "an unreachable ACTIVE worker" needing revival) ──

def test_a_running_task_with_a_real_current_run_is_an_active_worker():
    conn = _kanban_db([("t1", "tron", "running", 1000.0, None, 42)])
    pulses = check_mission_silence(conn, now=1000.0 + 999999, silence_after_seconds=0)
    assert pulses[0].is_active_worker is True
    assert pulses[0].current_run_id == 42


def test_blocked_with_no_current_run_is_never_an_active_worker():
    """Acceptance criterion 1: blocked+no-current-run excluded from active-worker framing --
    still silence-flagged (the surfacing purpose is preserved), just never called an active
    worker needing revival."""
    conn = _kanban_db([("t1", "tron", "blocked", 1000.0, None, None)])
    pulses = check_mission_silence(conn, now=1000.0 + 999999, silence_after_seconds=1800.0)
    assert pulses[0].silent is True  # still surfaced
    assert pulses[0].is_active_worker is False  # but never framed as an active worker


def test_running_but_stale_current_run_is_still_detected_as_silent():
    """Acceptance criterion 2: running+current-run stale must still be caught -- the correction
    narrows FRAMING, it must never regress genuine detection."""
    conn = _kanban_db([("t1", "tron", "running", 1000.0, None, 7)])
    pulses = check_mission_silence(conn, now=1000.0 + 999999, silence_after_seconds=1800.0)
    assert pulses[0].silent is True
    assert pulses[0].is_active_worker is True


def test_running_status_with_a_null_current_run_id_fails_closed():
    """Acceptance criterion 4: inconsistent status/run identity (status says running, but there
    is genuinely no current run pointer) must fail closed to 'not an active worker' -- the exact
    real-world case this correction exists for: status alone is not sufficient ground truth."""
    conn = _kanban_db([("t1", "tron", "running", 1000.0, None, None)])
    pulses = check_mission_silence(conn, now=1000.0 + 999999, silence_after_seconds=1800.0)
    assert pulses[0].is_active_worker is False
    assert pulses[0].silent is True  # still surfaced as blocked-attention, not silently dropped


def test_the_three_real_misrouted_cases_from_t_b95821c1_are_reproduced_and_fixed():
    """Direct regression test for the exact real cases MEGAMIND's correction card cites:
    t_254c44e8, t_6a3bfc75, t_9b70b742 -- all blocked, all current_run_id NULL."""
    conn = _kanban_db([
        ("t_254c44e8", "quality", "blocked", 1000.0, None, None),
        ("t_6a3bfc75", "platform", "blocked", 1000.0, None, None),
        ("t_9b70b742", "platform", "blocked", 1000.0, None, None),
    ])
    pulses = check_mission_silence(conn, now=1000.0 + 999999, silence_after_seconds=1800.0)
    assert len(pulses) == 3
    assert all(p.is_active_worker is False for p in pulses)
    assert all(p.silent is True for p in pulses)  # still surfaced, per the card's own contract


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


def test_a_resumed_task_is_judged_by_its_current_run_not_stale_original_started_at():
    """Found by independent review, a real and serious bug: tasks.started_at is written ONCE
    (COALESCE(started_at, ?) on the very first claim) and never refreshed on a later re-claim --
    confirmed directly against hermes_cli/kanban_db.py's own claim logic. Anchoring freshness on
    that stale column meant the exact corrective action MEDIC's own Tier 0 alert asks a human to
    take -- unblock and resume a stuck task -- made the task look IMMEDIATELY silent again,
    inheriting however many days of staleness the ORIGINAL claim accrued, instead of being judged
    by its own fresh, just-started run. Live-traced on the real install: 20 of 24 real blocked
    tasks would have hit exactly this the moment anyone resumed them."""
    two_weeks_ago = 1000.0
    now = two_weeks_ago + 14 * 86400 + 60.0  # resumed, now 60s into the new run
    conn = _kanban_db(
        [("t_resumed", "tron", "running", two_weeks_ago)],  # tasks.started_at: the STALE original claim
        runs=[
            ("t_resumed", two_weeks_ago),  # the STALE prior run (the real shape found live: a
            # resumed task carries BOTH an old, already-ended run row AND the fresh one -- a test
            # with only the fresh row present would pass even against a naive "just take the one
            # row" query that doesn't actually select the MOST RECENT run).
            ("t_resumed", now - 60.0),  # the fresh re-claim, 60s ago
        ],
    )
    pulses = check_mission_silence(conn, now=now, silence_after_seconds=1800.0)
    assert pulses[0].silent is False  # a worker running for 60s is not silent
    assert pulses[0].seconds_since_report == 60.0  # judged by the fresh run, not two weeks of staleness


def test_a_task_with_no_run_history_still_falls_back_to_tasks_started_at():
    """Every EXISTING test's real intent (no re-claim history) must be
    completely unaffected by this fix -- the COALESCE falls back to
    tasks.started_at exactly as before when task_runs has nothing for it."""
    conn = _kanban_db([("t1", "tron", "blocked", 1000.0)])  # no runs recorded at all
    pulses = check_mission_silence(conn, now=1000.0 + 3 * 3600, silence_after_seconds=1800.0)
    assert pulses[0].last_reported_at == 1000.0
    assert pulses[0].silent is True


def test_only_the_most_recent_run_counts_not_an_earlier_one():
    conn = _kanban_db(
        [("t1", "tron", "running", 1000.0)],
        runs=[("t1", 1000.0), ("t1", 5000.0), ("t1", 3000.0)],  # out of order on purpose
    )
    pulses = check_mission_silence(conn, now=5100.0, silence_after_seconds=1800.0)
    assert pulses[0].last_reported_at == 5000.0
    assert pulses[0].seconds_since_report == 100.0


def test_corrupt_run_started_at_does_not_shadow_a_perfectly_good_tasks_started_at():
    """Found by a second independent review round: an initial version of the run/task freshness
    fix used SQL-level COALESCE(run, task), which only falls back on NULL, not on a merely
    unparseable value -- a corrupt task_runs.started_at would have silently shadowed a perfectly
    good tasks.started_at before _safe_float ever got a chance to rescue it. The exact same
    failure class round 1 already fixed once for the started_at/comment pair, reintroduced one
    level earlier."""
    conn = _kanban_db(
        [("t1", "tron", "running", 1000.0)],  # a real, valid tasks.started_at
        runs=[("t1", "not-a-number")],  # a corrupt task_runs.started_at
    )
    pulses = check_mission_silence(conn, now=1000.0 + 100.0, silence_after_seconds=1800.0)
    assert pulses[0].last_reported_at == 1000.0  # the good tasks.started_at, not discarded
    assert pulses[0].silent is False


def test_nan_and_inf_run_started_at_do_not_poison_the_result():
    """Found by a fifth independent review round: SQLite's dynamic typing permits a string like
    'nan'/'inf'/'1e999' in a REAL column, and float() parses all three successfully -- no
    ValueError/TypeError -- so they slipped past the original _safe_float guard as real
    candidates. nan silently suppresses detection forever (nan compares False to everything, so
    max() with nan as a candidate never behaves as expected); inf/-inf produce a nonsensical
    seconds_since_report that can mask real silence or permanently false-positive page a real
    director. Same conservative 'can't prove liveness -> not silent' treatment as any other
    corrupt value, never silently accepted as a real timestamp."""
    for bad_value in ("nan", "inf", "-inf", "1e999"):
        conn = _kanban_db(
            [("t1", "tron", "running", 1000.0)],  # a real, valid fallback
            runs=[("t1", bad_value)],
        )
        pulses = check_mission_silence(conn, now=1000.0 + 100.0, silence_after_seconds=1800.0)
        assert pulses[0].last_reported_at == 1000.0, f"failed for {bad_value!r}"
        assert pulses[0].silent is False, f"failed for {bad_value!r}"


def test_null_tasks_started_at_with_a_real_run_row_still_judged_by_the_run():
    """A real, reachable shape on the actual install (7 such tasks confirmed on the real board):
    tasks.started_at is NULL but a real task_runs row exists."""
    conn = _kanban_db(
        [("t1", "tron", "running", None)],
        runs=[("t1", 1000.0)],
    )
    pulses = check_mission_silence(conn, now=1000.0 + 100.0, silence_after_seconds=1800.0)
    assert pulses[0].last_reported_at == 1000.0
    assert pulses[0].silent is False


def test_medics_own_dispatched_tasks_are_excluded_self_amplification_guard():
    """Found by independent review of the Decision 10 ladder wiring: MEDIC's own Tier 2/3
    dispatch creates real kanban tasks (created_by='medic') -- once claimed (running) or failed
    (blocked), those are exactly the shape this function watches. Without this exclusion, MEDIC's
    own remediation work going quiet for the silence threshold opens a NEW incident about itself, which the
    ladder escalates into MORE dispatches -- a real, confirmed self-amplifying doubling loop."""
    conn = _kanban_db([
        ("real-task", "tron", "blocked", 100.0),
        ("medic-dispatch", "oracle", "blocked", 100.0, "medic"),
    ])
    pulses = check_mission_silence(conn, now=1000.0 + 1800.0, silence_after_seconds=1800.0)
    assert [p.task_id for p in pulses] == ["real-task"]


def test_a_task_created_by_something_else_named_medic_like_is_not_excluded():
    """The exclusion is an exact match on created_by='medic', not a substring
    -- a real human/director task must never be silently swallowed by an
    overly broad guard."""
    conn = _kanban_db([("t1", "tron", "blocked", 100.0, "medic-helper")])
    pulses = check_mission_silence(conn, now=1000.0 + 1800.0, silence_after_seconds=1800.0)
    assert [p.task_id for p in pulses] == ["t1"]


# ── run_watcher_tick: Milestone 2's connector -- signals + heartbeat/silence checks ->
# PulseSnapshot -> is_911 -> IncidentLedger.observe, in one real tick. Real IncidentLedger (a real
# tmp_path JSONL file), real sqlite session_db/kanban_conn (the same _db/_kanban_db helpers used
# above), real medic_signals events (via record_tool_guardrail_halt against a real tmp_path
# events.jsonl) -- nothing here is mocked.

def test_heartbeat_stale_session_accumulates_missed_cycles_and_triggers_only_at_threshold(tmp_path, monkeypatch):
    """The design gap this connector had to resolve: check_top_level_heartbeats is a stateless,
    single-sweep elapsed-time read, but is_911's heartbeat gate is cycle-count-based -- the tick
    must carry a real, session-keyed counter across calls and only trigger once it actually
    reaches DEFAULT_MISSED_CYCLES_THRESHOLD, never sooner."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([("top1", None, None, 0.0)])  # never touched again -- stale every tick
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    state = initial_watcher_state()

    for tick in range(1, DEFAULT_MISSED_CYCLES_THRESHOLD):
        result = run_watcher_tick(
            session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=state, now=1000.0 * tick,
        )
        assert result.new_incidents == (), f"must not trigger before the threshold (tick {tick})"
        assert result.state.missed_heartbeat_cycles["top1"] == tick
        state = result.state

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=state,
        now=1000.0 * DEFAULT_MISSED_CYCLES_THRESHOLD,
    )
    assert len(result.new_incidents) == 1
    assert result.new_incidents[0].trigger_kind == "heartbeat_loss"
    assert result.new_incidents[0].session_id == "top1"


def test_recovering_heartbeat_resets_missed_cycles_to_zero(tmp_path, monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([("top1", None, None, 0.0)])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=initial_watcher_state(), now=1000.0,
    )
    assert result.state.missed_heartbeat_cycles["top1"] == 1

    session_db.execute("UPDATE sessions SET last_activity_at = 1000.0 WHERE id = 'top1'")
    session_db.commit()
    result2 = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=result.state, now=1005.0,
    )
    assert result2.state.missed_heartbeat_cycles["top1"] == 0
    assert result2.new_incidents == ()


def test_missed_cycles_state_drops_sessions_no_longer_open(tmp_path, monkeypatch):
    """A session that ends between ticks must not linger in the counter forever."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([("top1", None, None, 0.0)])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=initial_watcher_state(), now=1000.0,
    )
    assert "top1" in result.state.missed_heartbeat_cycles

    session_db.execute("UPDATE sessions SET ended_at = 999.0 WHERE id = 'top1'")
    session_db.commit()
    result2 = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=result.state, now=2000.0,
    )
    assert result2.state.missed_heartbeat_cycles == {}


def test_guardrail_halt_on_a_known_top_level_session_triggers_immediately(tmp_path, monkeypatch):
    """Decision 2/Test C: a guardrail block must trigger on the very first
    tick it's observed, never gated behind the heartbeat cycle count."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    record_tool_guardrail_halt("top1", action="block", code="identical_call", tool_name="web_search", count=5)
    session_db = _db([("top1", None, None, 1000.0)])  # healthy heartbeat
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1005.0,  # now=0.0: see this event, already recorded above
    )
    assert len(result.new_incidents) == 1
    assert result.new_incidents[0].trigger_kind == "tool_guardrail"
    assert result.new_incidents[0].session_id == "top1"
    assert result.state.missed_heartbeat_cycles["top1"] == 0  # heartbeat itself was healthy


def test_guardrail_halt_on_a_session_with_no_open_top_level_pulse_still_triggers(tmp_path, monkeypatch):
    """A delegated child's own session (or a session that ended between the
    halt and this tick) never appears in the top-level heartbeat sweep --
    the guardrail circuit breaker must not be silently dropped just because
    of that."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    record_tool_guardrail_halt("child-9", action="block", code="rate_limited", tool_name="shell_exec", count=1)
    session_db = _db([])  # child-9 never appears in the top-level sweep at all
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1000.0,  # now=0.0: see this event, already recorded above
    )
    assert len(result.new_incidents) == 1
    assert result.new_incidents[0].session_id == "child-9"
    assert result.new_incidents[0].trigger_kind == "tool_guardrail"


def test_mission_silence_creates_an_incident_keyed_by_task_id(tmp_path, monkeypatch):
    """The actual primary Job 1 signal (VooDoo direct correction) -- a
    silently-stuck kanban task is its own incident subject, identified by
    task_id, not by any real agent session."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([])
    kanban_conn = _kanban_db([("t_stuck", "tron", "blocked", 1000.0)])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    three_hours_later = 1000.0 + 3 * 3600

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=initial_watcher_state(),
        now=three_hours_later,
    )
    assert len(result.new_incidents) == 1
    assert result.new_incidents[0].session_id == "t_stuck"
    assert result.new_incidents[0].trigger_kind == "mission_silence"


def test_already_open_incident_is_not_reported_as_new_again(tmp_path, monkeypatch):
    """IncidentLedger.observe() returns the EXISTING active incident,
    unchanged, when one's already open -- re-confirming it every tick it
    stays open must not be reported as "new" each time."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([])
    kanban_conn = _kanban_db([("t_stuck", "tron", "blocked", 1000.0)])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    now = 1000.0 + 3 * 3600

    first = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=initial_watcher_state(), now=now,
    )
    assert len(first.new_incidents) == 1

    second = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=first.state, now=now + 60,
    )
    assert second.new_incidents == ()


def test_signal_cursor_advances_past_the_latest_processed_event(tmp_path, monkeypatch):
    """read_events_since is inclusive of its own boundary timestamp -- the
    cursor this connector carries forward must be nudged strictly past the
    latest event actually processed, or that same event would be re-read
    forever."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    from agent.medic_signals import read_events_since

    record_tool_guardrail_halt("top1", action="block", code="x", tool_name="y", count=1)
    session_db = _db([("top1", None, None, 1000.0)])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1005.0,  # now=0.0: see this event, already recorded above
    )
    assert len(result.new_incidents) == 1
    assert read_events_since(result.state.last_signal_ts) == []  # the processed event is now excluded


def test_all_clear_tick_produces_no_incidents(tmp_path, monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([("top1", None, None, 999.0)])
    kanban_conn = _kanban_db([("t1", "megamind", "running", 999.0)])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=initial_watcher_state(), now=1000.0,
    )
    assert result.new_incidents == ()


def test_initial_watcher_state_default_does_not_replay_a_pre_existing_event(tmp_path, monkeypatch):
    """Found by independent review: a bare last_signal_ts=0.0 default
    replays medic/events.jsonl's ENTIRE history on every gateway restart --
    a long-since-resolved incident from a months-old event would re-open as
    brand new. initial_watcher_state()'s default must seed the real current
    time, not zero, so a cold start only sees events from that moment
    forward."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    record_tool_guardrail_halt("old-session", action="block", code="x", tool_name="y", count=1)

    state = initial_watcher_state()  # no explicit now -- the safe, real-current-time default
    session_db = _db([])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=state, now=1000.0)
    assert result.new_incidents == ()  # the pre-existing event must not be replayed


def test_corrupt_ledger_does_not_prevent_the_heartbeat_counter_from_advancing(tmp_path, monkeypatch):
    """Found by independent review: reading ledger.active() FIRST meant a
    corrupt ledger line crashed the whole tick before the cross-tick
    heartbeat counter was ever computed. Since the counter can only reach
    threshold by accumulating across CONSECUTIVE ticks, a repeatable ledger
    failure would have permanently capped it at 1 forever -- heartbeat_loss
    detection silently dead while nothing outwardly looked wrong. The
    counter must be computed and returned regardless of ledger health."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([("top1", None, None, 0.0)])  # stale every tick
    kanban_conn = _kanban_db([])
    ledger_path = tmp_path / "incidents.jsonl"
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    ledger_path.write_text("not json at all\n", encoding="utf-8")  # a real corrupt ledger line
    ledger = IncidentLedger(ledger_path)

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1000.0,
    )
    assert result.new_incidents == ()  # can't safely dispatch against an unreadable ledger
    assert result.state.missed_heartbeat_cycles["top1"] == 1  # but the counter still advanced correctly


def test_multiple_distinct_guardrail_halts_in_one_tick_each_open_their_own_incident(tmp_path, monkeypatch):
    """Integration-level version of the same fix pinned directly in
    test_medic_incidents.py -- two different halts landing in the same tick
    must open two distinct incidents, not silently collapse into one."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    record_tool_guardrail_halt("top1", action="block", code="identical_call", tool_name="web_search", count=5)
    record_tool_guardrail_halt("top1", action="halt", code="rate_limited", tool_name="shell_exec", count=1)
    session_db = _db([("top1", None, None, 1000.0)])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1005.0,
    )
    assert len(result.new_incidents) == 2
    evidence_ids = {incident.evidence_id for incident in result.new_incidents}
    assert evidence_ids == {
        "top1:guardrail:web_search:identical_call", "top1:guardrail:shell_exec:rate_limited",
    }


def test_one_bad_event_does_not_stop_other_identities_in_the_same_tick(tmp_path, monkeypatch):
    """Found by independent review: an unsafe tool_name/code (rejected by
    TriggerObservation's own validation) raises INSIDE
    observations_from_snapshot, before any ledger interaction -- this must
    not stop every OTHER identity in the same tick from being correctly
    evaluated and reported."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    record_tool_guardrail_halt("bad-session", action="block", code="x", tool_name="mcp:claude@drive", count=1)
    record_tool_guardrail_halt("good-session", action="block", code="identical_call", tool_name="web_search", count=1)
    session_db = _db([])  # neither session appears in the top-level sweep -- both go via the orphan loop
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1000.0,
    )
    # Both identities get an incident: "good-session" its normal, specific one, and "bad-session"
    # the generic fallback (its own evidence_id is now per-EVENT guarded, per a second independent
    # review round -- the unsafe event is dropped, not the whole observation for that identity).
    assert len(result.new_incidents) == 2
    by_session = {incident.session_id: incident for incident in result.new_incidents}
    assert by_session["good-session"].evidence_id == "good-session:guardrail:web_search:identical_call"
    assert by_session["bad-session"].evidence_id == "bad-session:guardrail"  # generic, safe fallback


def test_turn_liveness_abort_events_are_never_deleted_or_corrupted_by_a_tick(tmp_path, monkeypatch):
    """This connector has no PulseSnapshot field or observation branch for
    turn_liveness_abort events yet (real future work, not this milestone) --
    they must be left unprocessed, and a tick must never delete or corrupt
    them (read_events_since is a pure re-scan of the log, not a consuming
    read, so a FRESH, independent read from 0.0 always sees every event
    regardless of what this connector's own cursor does -- see the separate
    test below for the real, narrower constraint on REUSING that cursor)."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    from agent.medic_signals import read_events_since, record_turn_liveness_abort

    record_turn_liveness_abort("top1", idle_seconds=650.0)
    session_db = _db([("top1", None, None, 1000.0)])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1005.0,
    )
    assert result.new_incidents == ()
    assert len(read_events_since(0.0, kinds={"turn_liveness_abort"})) == 1  # still there, cursor didn't eat it


def test_last_signal_ts_must_not_be_reused_as_a_cursor_for_a_different_kind(tmp_path, monkeypatch):
    """Found by a second independent review round: the first fix's own
    docstring/comment overclaimed that turn_liveness_abort events were left
    "un-cursor-advanced" in a sense safe for a future consumer to rely on.
    That's false -- MedicWatcherState.last_signal_ts advances to the latest
    GUARDRAIL timestamp seen, so a turn_liveness_abort event that occurred
    chronologically BEFORE that guardrail event ends up stranded behind the
    new cursor value. This test locks in the real, narrower guarantee this
    connector actually provides (the event itself is never deleted -- proven
    by reading from a truly independent 0.0 cursor) and explicitly documents,
    with a real reproduction, why naively reusing result.state.last_signal_ts
    for a different kind is NOT safe and must never be done."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    from agent.medic_signals import read_events_since, record_tool_guardrail_halt as record_guardrail
    from agent.medic_signals import record_turn_liveness_abort

    record_turn_liveness_abort("top1", idle_seconds=650.0)  # occurs first, chronologically earliest
    record_guardrail("top1", action="block", code="x", tool_name="y", count=1)  # occurs second
    session_db = _db([("top1", None, None, 1000.0)])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    result = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1005.0,
    )
    assert len(result.new_incidents) == 1  # the guardrail halt was correctly processed

    # The real, narrower guarantee: an independent, from-scratch cursor for the OTHER kind still
    # sees its event -- this is what a real future consumer must actually do.
    assert len(read_events_since(0.0, kinds={"turn_liveness_abort"})) == 1

    # The documented hazard, reproduced: naively reusing THIS connector's own advanced cursor for
    # the other kind incorrectly misses an event that occurred before it.
    assert read_events_since(result.state.last_signal_ts, kinds={"turn_liveness_abort"}) == []


def test_check_top_level_heartbeats_failure_preserves_the_counter_not_reset_to_empty(tmp_path, monkeypatch):
    """Found by a second independent review round: the first "Phase 1 always
    completes" fix still had an unguarded check_top_level_heartbeats() call
    -- a real, reachable failure (a locked DB, e.g.) raised out of the whole
    tick before new_state was ever built, discarding the counter exactly
    like the original bug. Must be guarded, and on failure the prior
    counter must be carried forward unchanged, not silently reset."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([("top1", None, None, 0.0)])
    kanban_conn = _kanban_db([])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    first = run_watcher_tick(
        session_db=session_db, kanban_conn=kanban_conn, ledger=ledger, state=initial_watcher_state(now=0.0),
        now=1000.0,
    )
    assert first.state.missed_heartbeat_cycles["top1"] == 1

    class _BoomSessionDB:
        def execute(self, *a, **k):
            raise RuntimeError("database is locked")

    second = run_watcher_tick(  # must not raise
        session_db=_BoomSessionDB(), kanban_conn=kanban_conn, ledger=ledger, state=first.state, now=1010.0,
    )
    assert second.new_incidents == ()
    assert second.state.missed_heartbeat_cycles == first.state.missed_heartbeat_cycles  # preserved, not reset


def test_check_mission_silence_failure_does_not_crash_the_tick(tmp_path, monkeypatch):
    """Same guarding as the heartbeat check, for the same reason -- a bare
    .execute() against a not-yet-provisioned kanban DB is a real, reachable
    failure mode, not a hypothetical."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    session_db = _db([("top1", None, None, 999.0)])
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    class _BoomKanbanConn:
        def execute(self, *a, **k):
            raise RuntimeError("no such table: tasks")

    result = run_watcher_tick(  # must not raise
        session_db=session_db, kanban_conn=_BoomKanbanConn(), ledger=ledger,
        state=initial_watcher_state(now=0.0), now=1000.0,
    )
    assert result.new_incidents == ()
