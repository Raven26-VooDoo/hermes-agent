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
    connect,
    encode_route_part,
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
