"""Supervision incidents must drain through kanban_notify_subs without a terminal event.

The production defect: the notifier only constructed a delivery when
``claim_unseen_events_for_sub`` returned task_events, so a live running task
with a pending outbox row never reached ``_deliver_supervision_incidents``.
"""

import asyncio

from gateway.config import Platform
from gateway.run import GatewayRunner
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_notify as kbn
from supervision.incident_pipeline import ingest, inspect


class RecordingAdapter:
    def __init__(self):
        self.sent = []
        self.handled = []

    async def send(self, chat_id, text, metadata=None):
        self.sent.append({"chat_id": chat_id, "text": text, "metadata": metadata or {}})

    async def handle_message(self, event):
        self.handled.append(event)


def _make_runner(adapter):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._kanban_sub_fail_counts = {}
    runner._kanban_dispatcher_lock_handle = object()
    return runner


async def _run_one_notifier_tick(monkeypatch, runner):
    real_sleep = asyncio.sleep

    async def fake_sleep(delay):
        if delay == 5:
            return None
        runner._running = False
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await runner._kanban_notifier_watcher(interval=1)


def test_supervision_incident_drains_without_terminal_event(tmp_path, monkeypatch):
    db_path = tmp_path / "supervision-drain.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="live worker", assignee="worker")
        kbn.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
        task = kb.get_task(conn, tid)
        assert task is not None and task.status != "done"
        _, events = kbn.unseen_events_for_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1",
            kinds=["completed", "blocked", "gave_up", "crashed", "timed_out", "status"],
        )
        assert events == []
    finally:
        conn.close()

    result = ingest(db_path, {
        "source": "test-detector",
        "cursor": 1,
        "task_id": tid,
        "run_id": "1",
        "event_id": f"worker-{tid}-1",
        "cause": "worker_lost",
    })
    assert result["status"] == "enqueued"

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1, adapter.sent
    assert adapter.sent[0]["chat_id"] == "chat-1"
    text = adapter.sent[0]["text"]
    assert tid in text
    assert "worker lost" in text.lower()

    state = inspect(db_path)
    assert state["outbox"][0]["state"] == "acknowledged"
    assert len(state["receipts"]) == 1
    assert state["receipts"][0]["route"] == "telegram:chat-1"
