"""gateway.run._housekeeping_medic_tick -- the actual live-wiring point (ECO-2026-000074 rebuild,
2026-09-10).

This is thin glue over already-independently-tested pieces (is_medic_active, run_watcher_tick,
send_tier0_alert, hermes_state_registry.acquire/release_or_close, kanban's connect_closing) --
matching this codebase's own convention of not re-testing every housekeeping chore's internals
individually (see gateway/run.py's other _housekeeping_* functions, none of which have their own
dedicated test file; their real behavior is pinned at the function they call). What IS worth its
own test here is the one property that matters most for a chore now unconditionally registered in
the live gateway: the default-off gate must short-circuit BEFORE touching any real resource
(SessionDB registry, kanban DB, Slack) when MEDIC is not activated.
"""
from __future__ import annotations

from types import SimpleNamespace

from gateway.medic_watcher import DEFAULT_MISSION_SILENCE_SECONDS
from gateway.run import (
    _housekeeping_medic_tick,
    _log_medic_tier0_outcome,
    _medic_incident_relevance_check,
    _SessionDBReadProxy,
)


def test_medic_tick_is_a_true_no_op_when_not_activated(monkeypatch):
    """The single most important safety property for an unconditionally-registered chore:
    when is_medic_active() is False, nothing else may run -- no SessionDB registry acquire, no
    kanban connection, no Slack send. Verified by NOT providing any of those (a real attempt to
    reach them would raise/fail loudly, since none are configured in this test)."""
    monkeypatch.setattr("gateway.medic_activation.is_medic_active", lambda runner: False)
    runner = SimpleNamespace(config=SimpleNamespace(medic={}))  # no medic config at all

    _housekeeping_medic_tick(runner, loop=None)  # must return immediately, no raise

    assert not hasattr(runner, "_medic_watcher_state")  # confirms the tick body never even started


class _FakeSessionDB:
    """Exposes both real SessionDB methods so the proxy's choice between them is observable."""

    def __init__(self, rows):
        self._rows = rows
        self.read_all_calls = []
        self.read_ctx_calls = 0

    def _read_all(self, sql, params=()):
        self.read_all_calls.append((sql, params))
        return self._rows

    def _read_ctx(self):
        self.read_ctx_calls += 1
        raise AssertionError("_read_ctx must never be used -- see the proxy's own docstring")


def test_session_db_read_proxy_uses_read_all_never_read_ctx():
    """Found by independent review: the original version held _read_ctx() open across the
    WHOLE tick (kanban I/O, ledger fsync) -- and _read_ctx's own fallback path can yield the
    WRITER connection under SessionDB's write lock, stalling every other state.db writer in the
    process for the tick's full duration. The fix uses _read_all (one bounded, complete read)
    instead; this pins that choice directly, not just indirectly via behavior."""
    fake_rows = [("s1", 1000.0)]
    fake_db = _FakeSessionDB(fake_rows)
    proxy = _SessionDBReadProxy(fake_db)

    result = proxy.execute("SELECT id, last_activity_at FROM sessions", ("param",))

    assert result.fetchall() == fake_rows
    assert fake_db.read_all_calls == [("SELECT id, last_activity_at FROM sessions", ("param",))]
    assert fake_db.read_ctx_calls == 0


def test_log_medic_tier0_outcome_logs_visibly_on_exception(caplog):
    """A raised exception from the scheduled coroutine must be logged at a
    VISIBLE level, not left to _housekeeping_chore's own DEBUG-only
    catch-all (which only wraps the SCHEDULING call, not this callback,
    which runs later, possibly on a different thread)."""
    import logging

    class _BoomFuture:
        def result(self):
            raise RuntimeError("boom")

    with caplog.at_level(logging.ERROR, logger="gateway.run"):
        _log_medic_tier0_outcome("medic-test-1", _BoomFuture())
    assert "medic-test-1" in caplog.text


def test_log_medic_tier0_outcome_logs_visibly_on_unconfirmed_voodoo_delivery(caplog):
    import logging
    from agent.medic_notify import Tier0Report

    class _RealFuture:
        def __init__(self, report):
            self._report = report

        def result(self):
            return self._report

    report = Tier0Report(
        incident_id="medic-test-2", voodoo_confirmed=False, team_confirmed=True,
        voodoo_error="send_failed",
    )
    with caplog.at_level(logging.ERROR, logger="gateway.run"):
        _log_medic_tier0_outcome("medic-test-2", _RealFuture(report))
    assert "medic-test-2" in caplog.text
    assert "send_failed" in caplog.text


def _real_kanban_conn(tasks, comments=(), runs=()):
    """tasks: list of (id, assignee, status, started_at), (..., created_by), or
    (..., created_by, current_run_id). Same real schema/shape agent.medic_watcher.check_mission_silence
    itself expects -- the relevance check now DELEGATES to that real function, not a re-derived
    proxy, so its own test fixture must match that function's real schema, not a simplified
    stand-in. current_run_id defaults to a real, non-NULL fake run id (1) when status == 'running'
    and NULL otherwise, matching real kanban data and preserving every existing test's own intent
    (see agent.medic_watcher's own _kanban_db fixture for the identical rationale). runs: list of
    (task_id, started_at) -- real task_runs rows; empty by default (falls back to tasks.started_at,
    matching every test that doesn't care about re-claim history)."""
    import sqlite3
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        "CREATE TABLE tasks(id TEXT PRIMARY KEY, assignee TEXT, status TEXT, started_at REAL, "
        "created_by TEXT, current_run_id INTEGER)"
    )
    conn.execute("CREATE TABLE task_comments(id INTEGER PRIMARY KEY, task_id TEXT, created_at REAL)")
    conn.execute("CREATE TABLE task_runs(id INTEGER PRIMARY KEY, task_id TEXT, started_at REAL)")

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


def _incident(trigger_kind, session_id):
    return SimpleNamespace(trigger_kind=trigger_kind, session_id=session_id, incident_id="medic-x")


def test_relevance_check_false_for_non_mission_silence_trigger_kinds_unconditionally():
    """Found by independent review: the FIRST version defaulted these to True (relevant) with no
    real way to verify that -- this install's own real ledger already had 9 old incidents from an
    abandoned prior MEDIC build (heartbeat_loss/process_loss/eco_governance_blocked, dead sessions
    from 2026-08-25 through 2026-09-03) that would have escalated with a garbage affected_task_id.
    Fixed: fail SAFE (do not escalate) for every trigger kind other than mission_silence, the only
    one with a real, verified relevance check today."""
    check = _medic_incident_relevance_check(_real_kanban_conn([]), now=1000.0)
    assert check(_incident("heartbeat_loss", "sess-1")) is False
    assert check(_incident("tool_guardrail", "sess-1")) is False
    assert check(_incident("process_loss", "sess-1")) is False
    assert check(_incident("eco_governance_blocked", "sess-1")) is False


def test_relevance_check_true_for_a_genuinely_still_silent_running_task():
    """Found by independent review: the FIRST version checked tasks.status
    IN ('running','blocked'), NOT the actual silence condition -- a task
    with a recent comment is not silent anymore. Fixed: delegate to the
    real check_mission_silence() itself. A 'running' task (an active
    worker that's gone quiet) is the genuinely escalation-eligible case."""
    conn = _real_kanban_conn([("t_1", "tron", "running", 100.0)])  # no comments, started long ago
    check = _medic_incident_relevance_check(conn, now=1000.0 + DEFAULT_MISSION_SILENCE_SECONDS)
    assert check(_incident("mission_silence", "t_1")) is True


def test_relevance_check_false_for_a_running_task_with_a_recent_comment(caplog):
    """The exact real bug confirmed live on this install (round 1): a task
    with a comment ten minutes ago is not silent anymore, but the old
    status-only check still said 'relevant'."""
    conn = _real_kanban_conn(
        [("t_1", "tron", "running", 100.0)], comments=[("t_1", 1000.0 + DEFAULT_MISSION_SILENCE_SECONDS - 300.0)],  # 5 min ago
    )
    check = _medic_incident_relevance_check(conn, now=1000.0 + DEFAULT_MISSION_SILENCE_SECONDS)
    assert check(_incident("mission_silence", "t_1")) is False


def test_relevance_check_false_for_a_genuinely_silent_blocked_task():
    """Found by a SECOND independent review round, via a live trace against
    this install's own real ledger: a 'blocked' task is PERMANENTLY silent
    by construction (no active worker will ever comment again), so it
    re-crosses the silence threshold forever -- a live trace showed this
    still produced 23 real Tier 2/3 escalations, just delayed rather than
    prevented, with the round-1 fix alone. Resolving a blocked task is a
    human decision (unblock it or archive it), not something automated
    paging can fix -- must never be escalation-eligible, no matter how long
    it's been silent. Tier 0 alerting is unaffected (out of scope for this
    function entirely); only automated ladder escalation is restricted."""
    conn = _real_kanban_conn([("t_1", "tron", "blocked", 100.0)])  # no comments, started long ago
    check = _medic_incident_relevance_check(conn, now=1000.0 + 999999.0)  # arbitrarily long silence
    assert check(_incident("mission_silence", "t_1")) is False


def test_relevance_check_false_for_a_running_task_with_no_current_run_id():
    """t_b95821c1 acceptance criterion 4/5: status == 'running' alone is not sufficient -- a
    genuine data inconsistency (no real current_run_id) must fail closed to 'not escalation
    eligible,' the same as blocked. Direct regression for the real cases the correction cites."""
    conn = _real_kanban_conn([("t_1", "tron", "running", 100.0, None, None)])  # running, but no current run
    check = _medic_incident_relevance_check(conn, now=1000.0 + 999999.0)
    assert check(_incident("mission_silence", "t_1")) is False


def test_relevance_check_false_for_an_archived_or_done_task():
    conn = _real_kanban_conn([("t_1", "tron", "done", 100.0)])
    check = _medic_incident_relevance_check(conn, now=1000.0 + 999999.0)
    assert check(_incident("mission_silence", "t_1")) is False


def test_relevance_check_false_when_the_task_no_longer_exists_at_all():
    check = _medic_incident_relevance_check(_real_kanban_conn([]), now=1000.0)
    assert check(_incident("mission_silence", "t_deleted")) is False


def test_relevance_check_is_computed_once_per_tick_not_once_per_incident():
    """Perf/correctness: the underlying sweep (the relevance check's ONLY
    real DB query) must run exactly once per tick (cached in the closure),
    not once per incident evaluated."""
    real_conn = _real_kanban_conn([("t_1", "tron", "blocked", 100.0), ("t_2", "tron", "blocked", 100.0)])
    call_count = {"n": 0}

    class _CountingConn:
        def execute(self_inner, *a, **k):
            call_count["n"] += 1
            return real_conn.execute(*a, **k)

    check = _medic_incident_relevance_check(_CountingConn(), now=1000.0 + DEFAULT_MISSION_SILENCE_SECONDS)
    check(_incident("mission_silence", "t_1"))
    check(_incident("mission_silence", "t_2"))
    check(_incident("mission_silence", "t_1"))

    assert call_count["n"] == 1


def test_relevance_check_fails_safe_on_a_db_error():
    """Found by independent review: the original version failed OPEN
    (treated an unverifiable incident as relevant) -- given the confirmed
    real bug where that exact posture let 9 pieces of ledger debris
    escalate, the relevance check now fails SAFE instead (cannot verify ->
    do not escalate), consistent with restricting automated escalation to
    only what can genuinely be confirmed."""
    class _BoomConn:
        def execute(self, sql, params=()):
            raise RuntimeError("db exploded")

    check = _medic_incident_relevance_check(_BoomConn(), now=1000.0)
    assert check(_incident("mission_silence", "t_1")) is False


# ── Integration: the actual `for incident in ledger.active(): advance_ladder(...)` loop, exactly
# as gateway/run.py's own _housekeeping_medic_tick runs it, with the REAL relevance check wired
# in. Found by independent review: this exact combination had zero test coverage before -- only
# its pieces were tested in isolation. This is the reproduction of the real, confirmed live bug
# (33 real incidents, most no longer relevant, all would have escalated) with the fix applied.

def test_ladder_loop_with_real_relevance_check_does_not_escalate_a_recently_commented_task(tmp_path, monkeypatch):
    """The exact real scenario found live on this install: a 'blocked' task
    with a recent comment must NOT escalate, even though it's an open
    incident sitting in the ledger."""
    from agent.medic_incidents import IncidentLedger, TriggerObservation
    from agent.medic_ladder import TIER1_TO_TIER2_SECONDS, advance_ladder
    from agent.medic_tier_progress import TierProgressStore
    from datetime import datetime, timezone

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_recent:mission-silence", treatment_authority="report-only:no-process-action",
    )
    incident = ledger.observe("t_recent", trigger, observed_at=datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc))
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    now = 1000.0 + TIER1_TO_TIER2_SECONDS + 10  # well past tier1->tier2, IF it were relevant
    conn = _real_kanban_conn(
        [("t_recent", "tron", "blocked", 100.0)], comments=[("t_recent", now - 300.0)],  # commented 5 min ago
    )
    is_still_relevant = _medic_incident_relevance_check(conn, now=now)

    outcomes = [
        advance_ladder(inc, progress_store, now=now, is_still_relevant=is_still_relevant)
        for inc in ledger.active()
    ]

    assert outcomes == [None]  # nothing escalated
    assert progress_store.get(incident.incident_id).last_tier is None  # nothing recorded either


def test_ladder_loop_with_real_relevance_check_does_escalate_a_genuinely_silent_running_task(tmp_path, monkeypatch):
    """The other half of the same real scenario: a genuinely still-silent
    RUNNING task (an active worker gone quiet -- the only status the
    ladder may escalate, per the second review round's own fix) must still
    escalate normally through the ladder."""
    from agent.medic_incidents import IncidentLedger, TriggerObservation
    from agent.medic_ladder import TIER1_TO_TIER2_SECONDS, advance_ladder
    from agent.medic_tier_progress import TierProgressStore
    from datetime import datetime, timezone

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_silent:mission-silence", treatment_authority="report-only:no-process-action",
    )
    ledger.observe("t_silent", trigger, observed_at=datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc))
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    now = 100.0 + DEFAULT_MISSION_SILENCE_SECONDS + 10.0  # started_at=100.0, past the silence threshold
    conn = _real_kanban_conn([("t_silent", "tron", "running", 100.0)])  # no comments, genuinely silent

    is_still_relevant = _medic_incident_relevance_check(conn, now=now)
    first_pass = [
        advance_ladder(inc, progress_store, now=now, is_still_relevant=is_still_relevant)
        for inc in ledger.active()
    ]
    assert first_pass[0].tier == "tier1"

    later = now + TIER1_TO_TIER2_SECONDS
    conn2 = _real_kanban_conn([("t_silent", "tron", "running", 100.0)])
    is_still_relevant2 = _medic_incident_relevance_check(conn2, now=later)
    second_pass = [
        advance_ladder(inc, progress_store, now=later, is_still_relevant=is_still_relevant2)
        for inc in ledger.active()
    ]
    assert second_pass[0].tier == "tier2"


def test_ladder_loop_never_escalates_a_permanently_blocked_task_across_many_ticks(tmp_path):
    """The exact real scenario a second independent review round confirmed live on this
    install: a 'blocked' task with no active worker re-crosses the silence threshold forever
    (nothing will ever comment on it again), so a naive per-tick relevance check alone still let
    23 real incidents escalate -- just delayed by 10-30 minutes rather than prevented. Simulates
    many ticks spanning well past every ladder timeout (Tier1->2, Tier2->3, and Tier3->escalation)
    and confirms the ladder NEVER progresses past "not relevant" for a permanently-blocked task,
    no matter how much wall-clock time passes."""
    from agent.medic_incidents import IncidentLedger, TriggerObservation
    from agent.medic_ladder import TIER3_TO_ESCALATION_SECONDS, advance_ladder
    from agent.medic_tier_progress import TierProgressStore
    from datetime import datetime, timezone

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_blocked_forever:mission-silence", treatment_authority="report-only:no-process-action",
    )
    ledger.observe("t_blocked_forever", trigger, observed_at=datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc))
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")

    start = 100.0
    tick_times = [start + 1800 + n * 600 for n in range(0, int(TIER3_TO_ESCALATION_SECONDS // 600) + 10)]
    for now in tick_times:
        conn = _real_kanban_conn([("t_blocked_forever", "tron", "blocked", start)])  # permanently blocked, never commented
        is_still_relevant = _medic_incident_relevance_check(conn, now=now)
        outcomes = [
            advance_ladder(inc, progress_store, now=now, is_still_relevant=is_still_relevant)
            for inc in ledger.active()
        ]
        assert outcomes == [None], f"escalated at tick now={now}"

    assert progress_store.get(list(ledger.active())[0].incident_id).last_tier is None


def test_ladder_loop_with_real_relevance_check_skips_non_mission_silence_debris(tmp_path):
    """The other confirmed real bug: old, unrelated trigger kinds already
    sitting in a shared ledger file (debris from an abandoned prior build)
    must never escalate -- only mission_silence can today."""
    from agent.medic_incidents import IncidentLedger, TriggerObservation
    from agent.medic_ladder import advance_ladder
    from agent.medic_tier_progress import TierProgressStore
    from datetime import datetime, timezone

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="heartbeat_loss", provenance="hermes_state.sessions.last_active",
        evidence_id="20260825_old_session:heartbeat-loss", treatment_authority="report-only:no-process-action",
    )
    ledger.observe(
        "20260825_old_session", trigger, observed_at=datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc),
    )
    progress_store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    conn = _real_kanban_conn([])
    is_still_relevant = _medic_incident_relevance_check(conn, now=99999999.0)

    outcomes = [
        advance_ladder(inc, progress_store, now=99999999.0, is_still_relevant=is_still_relevant)
        for inc in ledger.active()
    ]

    assert outcomes == [None]


# ── interactivity in-flight guard (found by independent red-team review: BLOCKER) ──

def test_log_medic_interactivity_outcome_clears_the_inflight_guard_on_success():
    from gateway.run import _log_medic_interactivity_outcome
    from types import SimpleNamespace

    class _RealFuture:
        def result(self):
            return None

    runner = SimpleNamespace(_medic_interactivity_poll_inflight=True)
    _log_medic_interactivity_outcome(runner, _RealFuture())
    assert runner._medic_interactivity_poll_inflight is False


def test_log_medic_interactivity_outcome_clears_the_inflight_guard_on_exception(caplog):
    """The guard must clear even when the poll itself raised -- otherwise a single failed poll
    would permanently wedge two-way interactivity off for the rest of this gateway's uptime."""
    import logging
    from gateway.run import _log_medic_interactivity_outcome
    from types import SimpleNamespace

    class _BoomFuture:
        def result(self):
            raise RuntimeError("boom")

    runner = SimpleNamespace(_medic_interactivity_poll_inflight=True)
    with caplog.at_level(logging.ERROR, logger="gateway.run"):
        _log_medic_interactivity_outcome(runner, _BoomFuture())
    assert runner._medic_interactivity_poll_inflight is False
    assert "MEDIC interactivity poll raised" in caplog.text


def _stub_medic_tick_dependencies(monkeypatch, tmp_path):
    """Stubs every real-resource dependency _housekeeping_medic_tick reaches for BEFORE the
    interactivity-scheduling decision this test suite cares about, so the guard logic itself can
    be exercised without a real SessionDB/kanban DB/event loop. Matches this file's own
    established convention (see test_medic_tick_is_a_true_no_op_when_not_activated) of stubbing
    at the exact module attribute a local import will resolve at call time."""
    from types import SimpleNamespace
    from gateway.medic_watcher import WatcherTickResult, MedicWatcherState

    monkeypatch.setattr("gateway.medic_activation.is_medic_active", lambda runner: True)
    monkeypatch.setattr(
        "gateway.medic_watcher.run_watcher_tick",
        lambda **kwargs: WatcherTickResult(state=MedicWatcherState(missed_heartbeat_cycles={}, last_signal_ts=0.0), new_incidents=()),
    )
    monkeypatch.setattr("hermes_state_registry.acquire", lambda: SimpleNamespace())
    monkeypatch.setattr("hermes_state_registry.release_or_close", lambda db: None)

    class _NullConn:
        def __enter__(self):
            return SimpleNamespace(execute=lambda *a, **k: SimpleNamespace(fetchall=lambda: [], fetchone=lambda: None))

        def __exit__(self, *a):
            return False

    monkeypatch.setattr("hermes_cli.kanban_db_connect.connect_closing", lambda **kwargs: _NullConn())
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))


def test_housekeeping_tick_skips_scheduling_interactivity_poll_when_already_inflight(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from gateway.run import _housekeeping_medic_tick

    _stub_medic_tick_dependencies(monkeypatch, tmp_path)
    schedule_calls = []
    monkeypatch.setattr("gateway.run.safe_schedule_threadsafe", lambda *a, **k: schedule_calls.append(a) or None)

    runner = SimpleNamespace(config=SimpleNamespace(medic={}), _medic_interactivity_poll_inflight=True)

    _housekeeping_medic_tick(runner, loop=None)  # must not raise

    assert schedule_calls == []  # the poll was never scheduled -- one was already in flight
    assert runner._medic_interactivity_poll_inflight is True  # untouched, still belongs to the earlier poll


def test_housekeeping_tick_schedules_and_sets_the_inflight_guard_when_not_already_set(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from gateway.run import _housekeeping_medic_tick

    _stub_medic_tick_dependencies(monkeypatch, tmp_path)
    schedule_calls = []

    class _FakeFuture:
        def add_done_callback(self, cb):
            self._cb = cb

    def _fake_schedule(coro, loop, **kwargs):
        coro.close()  # never actually run the real coroutine -- just observe that scheduling happened
        schedule_calls.append(True)
        return _FakeFuture()

    monkeypatch.setattr("gateway.run.safe_schedule_threadsafe", _fake_schedule)
    runner = SimpleNamespace(config=SimpleNamespace(medic={}))  # no _medic_interactivity_poll_inflight yet

    _housekeeping_medic_tick(runner, loop=None)  # must not raise

    assert schedule_calls == [True]  # the poll WAS scheduled
    assert runner._medic_interactivity_poll_inflight is True  # set BEFORE scheduling, not after


def test_housekeeping_tick_releases_the_guard_immediately_if_scheduling_itself_fails(tmp_path, monkeypatch):
    """Found by independent review: scheduling can itself fail (e.g. no event loop) -- the
    coroutine then never actually runs, so the done-callback that would normally clear the guard
    never fires either. The guard must be released right here, not left permanently stuck True."""
    from types import SimpleNamespace
    from gateway.run import _housekeeping_medic_tick

    _stub_medic_tick_dependencies(monkeypatch, tmp_path)

    def _failed_schedule(coro, loop, **kwargs):
        coro.close()
        return None  # safe_schedule_threadsafe's own documented failure return

    monkeypatch.setattr("gateway.run.safe_schedule_threadsafe", _failed_schedule)
    runner = SimpleNamespace(config=SimpleNamespace(medic={}))

    _housekeeping_medic_tick(runner, loop=None)  # must not raise

    assert runner._medic_interactivity_poll_inflight is False


# ── resolution lifecycle wiring (ORACLE's own independently-found gap, t_705d2709) ──

def test_housekeeping_tick_calls_the_resolution_check(tmp_path, monkeypatch):
    """Confirms the tick actually wires in the resolution check (the standalone function's own
    real behavior is covered in tests/agent/test_medic_resolution.py) -- this only pins that
    _housekeeping_medic_tick genuinely calls it every tick, not just that the function works in
    isolation."""
    from types import SimpleNamespace
    from gateway.run import _housekeeping_medic_tick

    _stub_medic_tick_dependencies(monkeypatch, tmp_path)
    monkeypatch.setattr("gateway.run.safe_schedule_threadsafe", lambda coro, loop, **k: (coro.close(), None)[1])

    calls = []
    monkeypatch.setattr(
        "agent.medic_resolution.resolve_recovered_mission_silence_incidents",
        lambda ledger, conn, **k: calls.append(1) or [],
    )
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    runner = SimpleNamespace(config=SimpleNamespace(medic={}))

    _housekeeping_medic_tick(runner, loop=None)  # must not raise

    assert calls == [1]


def test_housekeeping_tick_runs_the_ladder_before_the_resolution_check(tmp_path, monkeypatch):
    """Found by independent review: the fast-recovering-active-worker misclassification bug
    (see tests/agent/test_medic_audit_report.py's own regression test for the real-world effect)
    was caused by exactly this ordering being reversed. That test proves the CONCEPT using the
    real agent.medic_ladder/agent.medic_resolution modules directly, but nothing previously
    pinned the actual call order INSIDE _housekeeping_medic_tick itself -- a future accidental
    re-reversal here would silently reintroduce the bug with no test catching it. This does, by
    seeding a REAL incident into the real ledger file first so the ladder loop's own for-loop
    actually has something to iterate over (an empty ledger would make advance_ladder's call site
    unreached regardless of source order, proving nothing)."""
    from types import SimpleNamespace
    from gateway.run import _housekeeping_medic_tick
    from agent.medic_incidents import IncidentLedger, TriggerObservation
    from datetime import datetime, timezone

    _stub_medic_tick_dependencies(monkeypatch, tmp_path)
    monkeypatch.setattr("gateway.run.safe_schedule_threadsafe", lambda coro, loop, **k: (coro.close(), None)[1])
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))

    # Seed a real, open mission_silence incident at the exact path _housekeeping_medic_tick's own
    # default_incident_ledger() will resolve to under HERMES_HOME.
    ledger_path = tmp_path / "medic" / "incident-ledger.jsonl"
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    seed_ledger = IncidentLedger(ledger_path)
    seed_ledger.observe(
        "t_order_check",
        TriggerObservation(
            kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
            evidence_id="t_order_check:mission-silence", treatment_authority="report-only:no-process-action",
        ),
        observed_at=datetime.now(timezone.utc),
    )

    call_order = []
    monkeypatch.setattr("agent.medic_ladder.advance_ladder", lambda *a, **k: call_order.append("ladder") or None)
    monkeypatch.setattr(
        "agent.medic_resolution.resolve_recovered_mission_silence_incidents",
        lambda *a, **k: call_order.append("resolution") or [],
    )
    runner = SimpleNamespace(config=SimpleNamespace(medic={}))

    _housekeeping_medic_tick(runner, loop=None)  # must not raise

    assert call_order == ["ladder", "resolution"]


def test_housekeeping_tick_logs_each_real_resolution(tmp_path, monkeypatch, caplog):
    import logging
    from types import SimpleNamespace
    from gateway.run import _housekeeping_medic_tick
    from agent.medic_incidents import Incident
    from datetime import datetime, timezone

    _stub_medic_tick_dependencies(monkeypatch, tmp_path)
    monkeypatch.setattr("gateway.run.safe_schedule_threadsafe", lambda coro, loop, **k: (coro.close(), None)[1])

    fake_resolved = Incident(
        incident_id="medic-fake-1", session_id="t_fake", trigger_kind="mission_silence",
        provenance="x", evidence_id="x", treatment_authority="report-only:no-process-action",
        confirmation_count=1, state="resolved",
        source_observed_at=datetime.now(timezone.utc), detected_at=datetime.now(timezone.utc),
    )
    monkeypatch.setattr(
        "agent.medic_resolution.resolve_recovered_mission_silence_incidents",
        lambda ledger, conn, **k: [fake_resolved],
    )
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    runner = SimpleNamespace(config=SimpleNamespace(medic={}))

    with caplog.at_level(logging.INFO, logger="gateway.run"):
        _housekeeping_medic_tick(runner, loop=None)

    assert "medic-fake-1" in caplog.text
    assert "t_fake" in caplog.text
