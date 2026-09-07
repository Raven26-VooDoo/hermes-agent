"""Crash reclaim must ingest worker_lost into the live board DB, not a default c2 file.

Production defect: ``detect_crashed_workers`` called ``note_worker_lost`` without
a board/path, and ``note_worker_lost`` defaulted to ``kanban_db_path(board='c2')``.
"""

from pathlib import Path

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_dispatch as kbd
from supervision.incident_pipeline import inspect


def test_crash_ingest_writes_live_board_db_not_c2(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_CRASH_GRACE_SECONDS", "0")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_BOARD", raising=False)

    live_db = kb.kanban_db_path()
    c2_db = kb.kanban_db_path(board="c2")
    assert live_db != c2_db
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="crash ingest", assignee="worker")
        claimed = kb.claim_task(conn, tid)
        assert claimed is not None
        kbd._set_worker_pid(conn, tid, 98765)
        monkeypatch.setattr(kb, "_pid_alive", lambda pid: False)
        crashed = kbd.detect_crashed_workers(conn)
        assert crashed == [tid]
    finally:
        conn.close()

    live = inspect(live_db)
    assert live["outbox"], live
    assert live["outbox"][0]["task_id"] == tid
    assert live["outbox"][0]["cause"] == "worker_lost"
    assert not c2_db.exists() or not inspect(c2_db)["outbox"]
