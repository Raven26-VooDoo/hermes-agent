"""Independent detector must watch the live board DB in a separate process group."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from supervision.incident_pipeline import inspect
from supervision.runtime import spawn_independent_detector


def test_independent_detector_uses_live_board_and_separate_pgid(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_BOARD", raising=False)

    live_db = kb.kanban_db_path()
    c2_db = kb.kanban_db_path(board="c2")
    assert live_db != c2_db
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="detector topology", assignee="worker")
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            detector_pid = spawn_independent_detector(
                task_id=tid,
                run_id="1",
                worker_pid=worker.pid,
                conn=conn,
            )
            assert detector_pid, "independent detector must spawn against the live board"
            assert os.getpgid(detector_pid) != os.getpgid(os.getpid())

            deadline = time.time() + 5
            ready = live_db.parent / f".detector-ready-{tid}-1"
            while time.time() < deadline and not ready.is_file():
                time.sleep(0.05)
            assert ready.is_file(), "detector ready file must land beside the live board DB"

            worker.terminate()
            worker.wait(timeout=5)

            deadline = time.time() + 8
            live = {"outbox": []}
            while time.time() < deadline:
                live = inspect(live_db)
                if live["outbox"]:
                    break
                time.sleep(0.1)
            assert live["outbox"], live
            assert live["outbox"][0]["cause"] == "worker_lost"
            assert live["outbox"][0]["task_id"] == tid
            assert not c2_db.exists() or not inspect(c2_db)["outbox"]
        finally:
            if worker.poll() is None:
                worker.kill()
                worker.wait(timeout=5)
    finally:
        conn.close()
