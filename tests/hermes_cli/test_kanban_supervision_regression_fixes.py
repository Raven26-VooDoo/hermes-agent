"""Regression tests for gaps found by independent adversarial review (2026-09-07)
of the Step 3 supervision layer, after it was merged and found to have real,
reproduced bugs the original test suite's single-subscriber, single-incident
scenarios never exercised.
"""

from __future__ import annotations

import sqlite3
import time

from supervision.incident_pipeline import (
    _parse_route,
    acknowledge_delivery,
    claim_delivery,
    connect,
    encode_route_part,
    has_pending_outbox,
    ingest,
    route_is_approved,
)
from supervision.runtime import route_for_sub


def _add_notify_sub(conn, *, task_id, platform, chat_id, thread_id=""):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS kanban_notify_subs("
        "task_id TEXT, platform TEXT, chat_id TEXT, thread_id TEXT, delivery_mode TEXT DEFAULT 'notify')"
    )
    conn.execute(
        "INSERT INTO kanban_notify_subs(task_id,platform,chat_id,thread_id) VALUES(?,?,?,?)",
        (task_id, platform, chat_id, thread_id),
    )
    conn.commit()


def test_two_live_subscribers_both_receive_the_same_incident(tmp_path):
    """The original defect: once ANY one subscriber acknowledged an incident,
    the outbox row left 'pending' globally and every other live subscriber
    for the same task silently never received it."""
    db = tmp_path / "board.db"
    with connect(db) as conn:
        _add_notify_sub(conn, task_id="t1", platform="telegram", chat_id="chat-1")
        _add_notify_sub(conn, task_id="t1", platform="slack", chat_id="chat-2")

    result = ingest(db, {
        "source": "test", "cursor": 1, "task_id": "t1", "run_id": "1",
        "event_id": "worker-t1-1", "cause": "worker_lost",
    })
    assert result["status"] == "enqueued"

    sub1 = {"task_id": "t1", "platform": "telegram", "chat_id": "chat-1", "thread_id": ""}
    sub2 = {"task_id": "t1", "platform": "slack", "chat_id": "chat-2", "thread_id": ""}

    # drain_outbox_for_task resolves its own board path from HERMES_KANBAN_DB;
    # exercise the lower-level claim/ack pair directly against this isolated db.
    route1 = route_for_sub(sub1)
    route2 = route_for_sub(sub2)

    from supervision.incident_pipeline import claim_delivery

    claimed1 = claim_delivery(db, route=route1, approved=True, task_id="t1")
    assert claimed1 is not None, "subscriber 1 must be able to claim the incident"
    acknowledge_delivery(db, outbox_id=claimed1["id"], route=route1, approved=True)

    # The bug: this used to return None, because the row was no longer 'pending'.
    claimed2 = claim_delivery(db, route=route2, approved=True, task_id="t1")
    assert claimed2 is not None, "subscriber 2 must independently receive the same incident"
    assert claimed2["id"] == claimed1["id"]
    acknowledge_delivery(db, outbox_id=claimed2["id"], route=route2, approved=True)

    with connect(db) as conn:
        receipts = [dict(r) for r in conn.execute("SELECT * FROM receipts ORDER BY route")]
    assert len(receipts) == 2, receipts
    assert {r["route"] for r in receipts} == {route1, route2}

    # A third, never-subscribed route must be rejected outright, not silently
    # handed the incident.
    import pytest
    fake_sub = {"task_id": "t1", "platform": "telegram", "chat_id": "chat-999", "thread_id": ""}
    with pytest.raises(PermissionError):
        claim_delivery(db, route=route_for_sub(fake_sub), approved=True, task_id="t1")


def test_route_with_embedded_colon_round_trips_and_does_not_collide(tmp_path):
    """A naive split(':') decomposed a Matrix-style chat_id like '!abc:matrix.org'
    into the wrong (chat_id, thread_id) pair, and could make one subscription's
    route string collide with a different, unrelated live subscription."""
    db = tmp_path / "board.db"
    with connect(db) as conn:
        _add_notify_sub(conn, task_id="t1", platform="matrix", chat_id="!abc:matrix.org", thread_id="")
        _add_notify_sub(conn, task_id="t1", platform="telegram", chat_id="123", thread_id="456")

    matrix_sub = {"task_id": "t1", "platform": "matrix", "chat_id": "!abc:matrix.org", "thread_id": ""}
    route = route_for_sub(matrix_sub)
    platform, chat_id, thread_id = _parse_route(route)
    assert platform == "matrix"
    assert chat_id == "!abc:matrix.org", "the colon inside the chat_id must survive parsing intact"
    assert thread_id == ""

    assert route_is_approved(db, task_id="t1", route=route)

    # The old bug: 'matrix:!abc:matrix.org'.split(':') -> ['matrix', '!abc', 'matrix.org'],
    # which would have matched a completely different telegram sub with
    # chat_id='!abc', thread_id='matrix.org' if one existed. Confirm no such
    # accidental collision with an unrelated real subscription.
    telegram_sub = {"task_id": "t1", "platform": "telegram", "chat_id": "123", "thread_id": "456"}
    assert route_for_sub(telegram_sub) != route


def test_encode_route_part_escapes_and_unescapes_symmetrically():
    # Empty chat_id is intentionally excluded: it was never a valid route
    # component (chat_id is required, both before and after this fix).
    for raw in ["chat-1", "!abc:matrix.org", "back\\slash", "a:b:c"]:
        encoded = encode_route_part(raw)
        # round trip via the real parser: build a full two-part route and parse it back
        full = f"platform:{encoded}"
        _, decoded, _ = _parse_route(full)
        assert decoded == raw, (raw, encoded, decoded)


def test_emit_watch_disabled_records_more_than_one_incident_per_registry(tmp_path, monkeypatch):
    """The original defect: event_sequence was a fixed 1, so a second
    watch-cap trip in the same process silently collided with the first
    (cursor_conflict) and was dropped with zero indication anywhere."""
    monkeypatch.chdir(tmp_path)
    import tools.process_registry as pr

    db = tmp_path / "board.db"
    context = {
        "ledger_db": str(db), "source": "process-registry:t1:1:999",
        "event_sequence": 1, "task_id": "t1", "run_id": "1",
    }
    registry = pr.ProcessRegistry(supervision_context=context)

    # Two DIFFERENT sessions in the same registry instance both trip the cap.
    session_a = pr.ProcessSession(id="session-a", command="echo")
    session_b = pr.ProcessSession(id="session-b", command="echo")
    registry._emit_watch_disabled(session_a, suppressed=3, why="lifetime cap")
    registry._emit_watch_disabled(session_b, suppressed=5, why="lifetime cap")

    from supervision.incident_pipeline import inspect
    state = inspect(db)
    assert len(state["outbox"]) == 2, (
        "both watch-cap incidents must be recorded, not just the first: " + str(state["outbox"])
    )


def test_gc_never_purges_a_sub_with_an_undelivered_incident_even_if_another_sub_acked(tmp_path, monkeypatch):
    """The first fix for this exemption checked outbox.state, which is sticky
    and flips to 'acknowledged' as soon as ANY ONE live subscriber
    acknowledges a row -- reintroducing the exact orphan bug it existed to
    prevent, for any task with more than one subscriber. Found by a second
    independent review; this is the reproduction."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_notify as kbn
    from supervision.incident_pipeline import claim_delivery

    db_path = tmp_path / "gc-orphan.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="two subscribers", assignee="worker")
        kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-a")
        kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-b")

        result = ingest(db_path, {
            "source": "test", "cursor": 1, "task_id": tid, "run_id": "1",
            "event_id": f"worker-{tid}-1", "cause": "worker_lost",
        })
        assert result["status"] == "enqueued"

        route_a = route_for_sub({"task_id": tid, "platform": "telegram", "chat_id": "chat-a", "thread_id": ""})
        claimed = claim_delivery(db_path, route=route_a, approved=True, task_id=tid)
        assert claimed is not None
        acknowledge_delivery(db_path, outbox_id=claimed["id"], route=route_a, approved=True)
        # chat-b never claims or acknowledges anything -- it's still owed this incident.

        old_ts = int(time.time()) - 31 * 86400
        conn.execute("UPDATE tasks SET status='done', completed_at=? WHERE id=?", (old_ts, tid))
        conn.commit()

        purged = kbn.purge_stale_done_notify_subs(conn, max_age_days=30)
        remaining = [
            dict(r) for r in conn.execute(
                "SELECT * FROM kanban_notify_subs WHERE task_id=?", (tid,)
            )
        ]
    finally:
        conn.close()

    assert purged == 0, (
        "neither subscription may be purged while chat-b's incident is still undelivered: "
        f"purged={purged}, remaining={remaining}"
    )
    assert len(remaining) == 2


def test_drain_delivers_full_backlog_to_a_lagging_second_subscriber_in_one_pass(tmp_path, monkeypatch):
    """The first fix sized the per-route claim loop from the same sticky
    outbox.state column: once subscriber A drained and acknowledged
    everything (flipping state to 'acknowledged' for every row), a lagging
    subscriber B's own drain call saw zero 'pending' rows and only claimed
    one incident per notifier tick instead of its real 5-incident backlog."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_notify as kbn
    from supervision.runtime import drain_outbox_for_task

    db_path = tmp_path / "drain-lag.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="lagging subscriber", assignee="worker")
        kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-a")
        kbn.add_notify_sub(conn, task_id=tid, platform="slack", chat_id="chat-b")
    finally:
        conn.close()

    for i in range(5):
        result = ingest(db_path, {
            "source": "test", "cursor": i + 1, "task_id": tid, "run_id": "1",
            "event_id": f"incident-{i}", "cause": "watch_disabled",
        })
        assert result["status"] == "enqueued"

    sub_a = {"task_id": tid, "platform": "telegram", "chat_id": "chat-a", "thread_id": ""}
    sub_b = {"task_id": tid, "platform": "slack", "chat_id": "chat-b", "thread_id": ""}

    from supervision.runtime import acknowledge_claimed
    # drain_outbox_for_task resolves the board path via board_db_path(board),
    # which defaults to DEFAULT_BOARD ("c2") when board is None -- matching
    # what HERMES_KANBAN_DB / kb.init_db() set up above.
    rows_a = drain_outbox_for_task(tid, sub_a)
    for row in rows_a:
        acknowledge_claimed(row, sub_a)
    assert len(rows_a) == 5, "subscriber A should drain its full backlog in one pass"

    rows_b = drain_outbox_for_task(tid, sub_b)
    assert len(rows_b) == 5, (
        "subscriber B, having claimed nothing yet, must still see its full "
        f"5-incident backlog in one pass, not be throttled to 1: got {len(rows_b)}"
    )


def test_worker_run_outcome_suppresses_alert_on_clean_completion(tmp_path):
    """The original defect: the detector fired worker_lost whenever the
    worker PID disappeared for ANY reason, including a perfectly normal,
    successful exit -- meaning every completed task would eventually
    generate a false crash alert."""
    from supervision.independent_detector import worker_run_outcome

    db = tmp_path / "board.db"
    with sqlite3.connect(db) as conn:
        conn.execute(
            "CREATE TABLE task_runs(id INTEGER PRIMARY KEY, task_id TEXT, outcome TEXT)"
        )
        conn.execute("INSERT INTO task_runs(id, task_id, outcome) VALUES (1, 't1', 'completed')")
        conn.commit()

    outcome = worker_run_outcome(db, "t1", "1", timeout=1.0, interval=0.05)
    assert outcome == "completed"

    # A genuinely crashed run must NOT be suppressed.
    with sqlite3.connect(db) as conn:
        conn.execute("INSERT INTO task_runs(id, task_id, outcome) VALUES (2, 't1', 'crashed')")
        conn.commit()
    outcome2 = worker_run_outcome(db, "t1", "2", timeout=1.0, interval=0.05)
    assert outcome2 == "crashed"

    # No run row at all within the grace window -- a genuine anomaly, must
    # return None (caller then still fires worker_lost).
    outcome3 = worker_run_outcome(db, "t1", "999", timeout=0.3, interval=0.05)
    assert outcome3 is None


def test_clean_worker_exit_outcomes_beyond_completed_are_also_suppressed():
    """The first version of this fix only suppressed outcome=='completed'.
    A worker that blocks on human input (kanban_block), hands off for
    review (kanban_request_review), a reviewer sending work back to the
    implementer (kanban_request_changes), or self-schedules a resume exits
    its own process just as cleanly and intentionally -- these are
    everyday, routine exits, not crashes. blocked/review_requested/
    scheduled were found missing by a third independent review pass;
    changes_requested was found missing from THAT fix by a fourth pass,
    cross-checked against the codebase's own two outcome-classification
    tables (kanban_db.py's _RUN_OUTCOME_TERMINAL_STATUS, goals.py's
    _KANBAN_TERMINAL_STATUSES), both of which already treat it as a
    legitimate clean terminal handoff."""
    from supervision.independent_detector import CLEAN_WORKER_EXIT_OUTCOMES

    for clean_outcome in (
        "completed", "blocked", "review_requested", "changes_requested", "scheduled",
    ):
        assert clean_outcome in CLEAN_WORKER_EXIT_OUTCOMES, clean_outcome

    # Genuine failures, and the dispatcher's own already-recorded anomalies,
    # must NOT be in the suppression set.
    for real_incident_outcome in (
        "crashed", "timed_out", "spawn_failed", "gave_up", "reclaimed", "stale",
    ):
        assert real_incident_outcome not in CLEAN_WORKER_EXIT_OUTCOMES, real_incident_outcome


def test_gc_exemption_counts_only_acknowledged_deliveries_not_merely_leased(tmp_path, monkeypatch):
    """Residual gap in the first version of the GC-orphan fix: it counted a
    delivery in ANY state (including 'leased' -- claimed but never actually
    sent, e.g. because the notifier crashed mid-delivery) as if it were
    'acknowledged'. If every live subscriber independently claimed the same
    incident but none of them ever truly delivered it, the exemption's own
    delivery-count check could still reach the live-subscriber count and let
    the GC purge every subscription anyway. Found by a third independent
    review pass."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_notify as kbn
    from supervision.incident_pipeline import claim_delivery

    db_path = tmp_path / "gc-leased-only.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="crash-storm subscribers", assignee="worker")
        kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-a")
        kbn.add_notify_sub(conn, task_id=tid, platform="slack", chat_id="chat-b")

        result = ingest(db_path, {
            "source": "test", "cursor": 1, "task_id": tid, "run_id": "1",
            "event_id": f"worker-{tid}-1", "cause": "worker_lost",
        })
        assert result["status"] == "enqueued"

        # BOTH subscribers claim (lease) the incident, but NEITHER ever
        # acknowledges it -- simulating every notifier crashing mid-send.
        route_a = route_for_sub({"task_id": tid, "platform": "telegram", "chat_id": "chat-a", "thread_id": ""})
        route_b = route_for_sub({"task_id": tid, "platform": "slack", "chat_id": "chat-b", "thread_id": ""})
        claimed_a = claim_delivery(db_path, route=route_a, approved=True, task_id=tid)
        claimed_b = claim_delivery(db_path, route=route_b, approved=True, task_id=tid)
        assert claimed_a is not None and claimed_b is not None
        # No acknowledge_delivery call for either -- both stay 'leased'.

        old_ts = int(time.time()) - 31 * 86400
        conn.execute("UPDATE tasks SET status='done', completed_at=? WHERE id=?", (old_ts, tid))
        conn.commit()

        purged = kbn.purge_stale_done_notify_subs(conn, max_age_days=30)
        remaining = [
            dict(r) for r in conn.execute("SELECT * FROM kanban_notify_subs WHERE task_id=?", (tid,))
        ]
    finally:
        conn.close()

    assert purged == 0, (
        "an incident that was only leased, never truly acknowledged by anyone, "
        f"must not let the GC purge its subscribers: purged={purged}, remaining={remaining}"
    )
    assert len(remaining) == 2


def test_gc_exemption_survives_subscriber_churn(tmp_path, monkeypatch):
    """The second version of the GC-orphan fix compared an aggregate
    acknowledged-delivery COUNT against a live-subscriber COUNT. Under
    subscriber churn -- one route unsubscribes after acknowledging, a
    brand-new route subscribes and has never seen the incident -- the
    counts can coincide (1 ack, 1 live sub) even though the NEW subscriber
    never received anything, and the sub was purged anyway. Found by a
    fifth independent review pass, reproduced. The fix must check that
    EVERY currently-live route specifically has its own acknowledged
    delivery, not just that the counts happen to match."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_notify as kbn
    from supervision.incident_pipeline import claim_delivery

    db_path = tmp_path / "gc-churn.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="churned subscribers", assignee="worker")
        kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-old")

        result = ingest(db_path, {
            "source": "test", "cursor": 1, "task_id": tid, "run_id": "1",
            "event_id": f"worker-{tid}-1", "cause": "worker_lost",
        })
        assert result["status"] == "enqueued"

        route_old = route_for_sub({"task_id": tid, "platform": "telegram", "chat_id": "chat-old", "thread_id": ""})
        claimed = claim_delivery(db_path, route=route_old, approved=True, task_id=tid)
        assert claimed is not None
        acknowledge_delivery(db_path, outbox_id=claimed["id"], route=route_old, approved=True)

        # chat-old unsubscribes; a brand-new chat-new subscribes. It has
        # never seen this incident.
        kbn.remove_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-old")
        kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-new")

        old_ts = int(time.time()) - 31 * 86400
        conn.execute("UPDATE tasks SET status='done', completed_at=? WHERE id=?", (old_ts, tid))
        conn.commit()

        purged = kbn.purge_stale_done_notify_subs(conn, max_age_days=30)
        remaining = [
            dict(r) for r in conn.execute("SELECT * FROM kanban_notify_subs WHERE task_id=?", (tid,))
        ]
    finally:
        conn.close()

    assert purged == 0, (
        "chat-new never received the incident and must not be purged just "
        f"because chat-old's earlier ack happens to match the live-sub count: "
        f"purged={purged}, remaining={remaining}"
    )
    assert len(remaining) == 1
    assert remaining[0]["chat_id"] == "chat-new"


def test_rate_limited_is_a_clean_worker_exit_outcome():
    """A worker that hits a provider rate/billing wall deliberately exits
    with KANBAN_RATE_LIMIT_EXIT_CODE -- the dispatcher's own
    _record_task_failure explicitly treats this as neutral, not a task
    failure. Without this in the allowlist, every routine rate-limit pause
    still fired a false worker_lost alert. Found by a fifth independent
    review pass."""
    from supervision.independent_detector import CLEAN_WORKER_EXIT_OUTCOMES
    assert "rate_limited" in CLEAN_WORKER_EXIT_OUTCOMES


def test_crash_detection_uses_the_real_run_id_not_the_worker_pid(tmp_path, monkeypatch):
    """detect_crashed_workers re-queried tasks.current_run_id AFTER
    _reclaim_dead_workers's own txn had already committed -- but that txn's
    _end_run call nulls current_run_id as part of closing the run, so the
    re-query always returned None and silently fell back to the OS pid.
    spawn_independent_detector uses the REAL run_id for its own event_id,
    so the two paths' identities never matched and the intended dedup
    (documented since round 1: 'harmlessly deduplicated against the
    dispatcher's own report if both fire') could never actually collapse
    them -- a single crash produced two separate operator notifications.
    Found by a fifth independent review pass, reproduced against the real
    dispatch code."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd

    db_path = tmp_path / "crash-run-id.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setattr(kbd._kb, "_host_prefix", lambda: "testhost:")
    monkeypatch.setattr(kbd._kb, "_pid_alive", lambda pid: False)
    monkeypatch.setattr(kbd._kb, "_resolve_crash_grace_seconds", lambda: 0)
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="crashing worker", assignee="worker")
        claimed = kb.claim_task(conn, tid, ttl_seconds=60)
        assert claimed is not None
        real_run_id = claimed.current_run_id
        assert real_run_id is not None
        fake_pid = 999999
        conn.execute(
            "UPDATE tasks SET worker_pid=?, claim_lock=? WHERE id=?",
            (fake_pid, "testhost:whatever", tid),
        )
        conn.commit()

        sweep = kbd._reclaim_dead_workers(conn)
        assert sweep.crash_details, "the dead worker must be captured as a crash"
        _tid, _pid, _claimer, _protocol_violation, _error_text, captured_run_id = sweep.crash_details[0]
        assert captured_run_id == real_run_id, (
            "crash_details must carry the SAME run_id spawn_independent_detector "
            f"would have used, not fall back to the pid: {captured_run_id!r} != {real_run_id!r}"
        )
    finally:
        conn.close()


def test_pre_existing_single_pk_receipts_table_migrates_and_preserves_data(tmp_path):
    """CREATE TABLE IF NOT EXISTS never alters an existing table. A database
    whose receipts table was created before the multi-subscriber redesign
    (single-column PK on outbox_id alone) stayed stuck on that old shape
    forever, and the very first real acknowledge_delivery() call against it
    failed outright with "ON CONFLICT clause does not match any PRIMARY KEY
    or UNIQUE constraint" -- confirmed LIVE in production during the actual
    end-to-end test of this feature, not just found by review. The claimed
    incident was stuck 'leased' and could never actually be acknowledged."""
    import sqlite3
    from supervision.incident_pipeline import connect

    db = tmp_path / "pre-existing-old-schema.db"
    # Simulate exactly what the real production database looked like: an
    # outbox table plus a receipts table in the OLD (pre-redesign) shape,
    # with one real row already in it.
    setup = sqlite3.connect(db)
    setup.execute("CREATE TABLE outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT)")
    setup.execute("INSERT INTO outbox(id, task_id) VALUES (1, 't1')")
    setup.execute(
        "CREATE TABLE receipts(outbox_id INTEGER PRIMARY KEY, acknowledged_ns INTEGER NOT NULL, "
        "route TEXT NOT NULL, FOREIGN KEY(outbox_id) REFERENCES outbox(id))"
    )
    setup.execute("INSERT INTO receipts(outbox_id, acknowledged_ns, route) VALUES (1, 123456, 'telegram:chat-1')")
    setup.commit()
    setup.close()

    conn = connect(db)  # this is the real, current connect() -- must self-heal on open
    pk_columns = {
        row[1]: row[5]
        for row in conn.execute("PRAGMA table_info(receipts)")
        if row[5]  # pk > 0
    }
    assert pk_columns == {"outbox_id": 1, "route": 2}, (
        f"receipts table must migrate to composite PK(outbox_id,route): {pk_columns!r}"
    )

    preserved = [dict(r) for r in conn.execute("SELECT * FROM receipts")]
    assert preserved == [{"outbox_id": 1, "route": "telegram:chat-1", "acknowledged_ns": 123456}]

    # The exact failing pattern from production: a DIFFERENT route
    # acknowledging the SAME outbox row must now succeed instead of raising.
    conn.execute(
        "INSERT INTO receipts(outbox_id,route,acknowledged_ns) VALUES(1,'slack:C0BNXCL1J7R',999) "
        "ON CONFLICT(outbox_id,route) DO UPDATE SET acknowledged_ns=excluded.acknowledged_ns"
    )
    conn.commit()
    assert conn.execute("SELECT count(*) FROM receipts").fetchone()[0] == 2


def test_receipts_migration_refuses_to_silently_drop_an_unexpected_extra_column(tmp_path):
    """Found by independent review: the migration's explicit column list
    (outbox_id/route/acknowledged_ns) means any OTHER column on a drifted
    old receipts table -- one holding real data -- would be silently
    dropped forever on DROP TABLE with no error at all. This table already
    drifted from its current shape completely undetected once before (that
    is the whole reason this migration exists), so guessing past a second,
    different kind of drift is not safe. Migration must refuse and raise
    rather than quietly discard data."""
    import sqlite3
    from supervision.incident_pipeline import connect

    db = tmp_path / "drifted-receipts.db"
    setup = sqlite3.connect(db)
    setup.execute("CREATE TABLE outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT)")
    setup.execute("INSERT INTO outbox(id, task_id) VALUES (1, 't1')")
    setup.execute(
        "CREATE TABLE receipts(outbox_id INTEGER PRIMARY KEY, acknowledged_ns INTEGER NOT NULL, "
        "route TEXT NOT NULL, delivery_channel TEXT, FOREIGN KEY(outbox_id) REFERENCES outbox(id))"
    )
    setup.execute(
        "INSERT INTO receipts(outbox_id, acknowledged_ns, route, delivery_channel) "
        "VALUES (1, 123456, 'telegram:chat-1', 'push')"
    )
    setup.commit()
    setup.close()

    try:
        connect(db)
        assert False, "must raise rather than silently drop the delivery_channel column's data"
    except RuntimeError as exc:
        assert "delivery_channel" in str(exc)

    # And the original table must be untouched -- refusing must not itself
    # destroy data via a partial/aborted migration attempt.
    check = sqlite3.connect(db)
    row = check.execute(
        "SELECT outbox_id, acknowledged_ns, route, delivery_channel FROM receipts"
    ).fetchone()
    assert row == (1, 123456, "telegram:chat-1", "push")
    check.close()


def test_has_pending_outbox_still_reports_pending_after_lease_expires_unacknowledged(tmp_path):
    """Found live: t_101c5b9f's real Slack notification was claimed (a
    'leased' outbox_deliveries row was inserted) but its acknowledge failed
    (the receipts-table schema bug), leaving that row stuck 'leased'
    forever. has_pending_outbox's per-route check used a bare NOT EXISTS
    against outbox_deliveries -- ANY row, regardless of state, counted as
    "already handled" -- so once a claim's acknowledge fails for any
    reason, this outer gate (gateway/kanban_watchers_notifier.py's
    _claim_for_sub) permanently stops even attempting redelivery on every
    future tick, forever, even after whatever broke the acknowledge is
    fixed: this gate runs upstream of claim_delivery's own expired-lease
    reclaim, so that self-healing code path never gets a chance to run."""
    db = tmp_path / "board.db"
    with connect(db) as conn:
        _add_notify_sub(conn, task_id="t1", platform="slack", chat_id="chat-1")
    ingest(db, {"source": "s", "cursor": 1, "task_id": "t1", "run_id": "r1",
                "event_id": "e1", "cause": "worker_lost"})

    route = "slack:chat-1"
    claim_delivery(db, route=route, approved=True, task_id="t1", lease_duration_ns=1)
    time.sleep(0.01)  # let the 1ns lease actually expire

    with connect(db) as conn:
        assert has_pending_outbox(conn, "t1", route=route) is True, (
            "an expired, never-acknowledged lease must still count as pending -- "
            "otherwise a single failed acknowledge permanently starves this route"
        )

    # And the normal retry path actually recovers it once the outer gate
    # lets it through: claim_delivery's own reclaim (unrelated to this fix,
    # already existed) picks the row back up and it can now be acknowledged.
    reclaimed = claim_delivery(db, route=route, approved=True, task_id="t1")
    assert reclaimed is not None
    acknowledge_delivery(db, outbox_id=reclaimed["id"], route=route, approved=True)
    with connect(db) as conn:
        assert has_pending_outbox(conn, "t1", route=route) is False


def test_drain_reclaims_multiple_stuck_expired_leases_in_one_call(tmp_path, monkeypatch):
    """Found by independent review alongside the has_pending_outbox fix:
    drain_outbox_for_task sized its claim loop from a pending COUNT that
    used the same bare-NOT-EXISTS logic (any existing delivery row, even a
    stuck expired lease, counted as "already handled" and wasn't counted
    as pending). With several incidents all stuck on expired leases at
    once (e.g. several crashes before a restart), the old count-plus-one
    loop only recovered ONE of them per call instead of the whole backlog.
    drain_outbox_for_task must now loop on claim_delivery's own answer
    directly and recover all of them in a single call."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_notify as kbn
    from supervision.runtime import drain_outbox_for_task

    db_path = tmp_path / "drain-stuck-leases.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="stuck leases", assignee="worker")
        kbn.add_notify_sub(conn, task_id=tid, platform="slack", chat_id="chat-a")
    finally:
        conn.close()

    for i in range(4):
        result = ingest(db_path, {
            "source": "test", "cursor": i + 1, "task_id": tid, "run_id": "1",
            "event_id": f"incident-{i}", "cause": "watch_disabled",
        })
        assert result["status"] == "enqueued"

    route = "slack:chat-a"
    # Simulate several past ticks that each claimed one incident but crashed
    # (or hit the acknowledge bug) before acknowledging it -- every one of
    # these is stuck on an already-expired lease, exactly like the real
    # production t_101c5b9f incident.
    for _ in range(4):
        claimed = claim_delivery(db_path, route=route, approved=True, task_id=tid, lease_duration_ns=1)
        assert claimed is not None
    time.sleep(0.01)

    sub = {"task_id": tid, "platform": "slack", "chat_id": "chat-a", "thread_id": ""}
    rows = drain_outbox_for_task(tid, sub)
    assert len(rows) == 4, "all 4 stuck-expired-lease incidents must be reclaimed in one call"


def test_detector_write_error_persists_a_discoverable_trace(tmp_path):
    """Found by independent review: independent_detector.py's subprocess has
    stdout/stderr both sent to DEVNULL by its spawner and nothing waits on
    its exit code -- an unhandled exception from ingest() was completely
    invisible, on the one call path in the whole system with zero exception
    handling, for the detector that exists specifically to catch everything
    else already having gone wrong."""
    import json as _json

    from supervision.independent_detector import _write_detector_error

    _write_detector_error(tmp_path, "t1", "42", "worker_lost", RuntimeError("boom"))

    error_file = tmp_path / ".detector-error-t1-42"
    assert error_file.exists()
    payload = _json.loads(error_file.read_text())
    assert payload["context"] == "worker_lost"
    assert "boom" in payload["error"]
