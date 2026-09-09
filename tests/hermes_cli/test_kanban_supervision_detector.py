"""Independent detector must watch the live board DB in a separate process group."""

from __future__ import annotations

import os
import signal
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


def test_independent_detector_catches_a_sigkilled_worker_without_waiting_for_zombie_reap(tmp_path, monkeypatch):
    """Found live 2026-09-09, via a real end-to-end kill test: a killed
    process becomes a zombie until its actual parent reaps it via waitpid,
    and ``ps -p <pid>`` keeps reporting a zombie as present -- with its
    ORIGINAL start time, indistinguishable from alive -- until that reap
    happens. The independent detector is deliberately spawned in its own
    process group (so a crashing worker can't take it down too), which
    also means it is NOT the worker's parent and cannot reap it itself.
    Without the fix, a direct SIGKILL took 51 seconds to be detected (the
    dispatcher's own, much slower periodic sweep happened to reap the
    zombie first) instead of the ~2-3s this loop is designed for.

    This test deliberately does NOT call worker.wait()/.poll() after the
    kill, to reproduce the real shape: the sibling test above calls
    worker.wait() immediately after terminate(), which itself acts as a
    reaper (the test process IS that worker's real parent) and completely
    masked this exact bug -- a production dispatcher's own tick is what
    finally reaps a real crashed worker, not the independent detector.
    """
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_BOARD", raising=False)

    live_db = kb.kanban_db_path()
    kb.init_db()

    conn = kbc.connect()
    try:
        tid = kb.create_task(conn, title="zombie kill detection", assignee="worker")
        worker = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        try:
            detector_pid = spawn_independent_detector(
                task_id=tid, run_id="1", worker_pid=worker.pid, conn=conn,
            )
            assert detector_pid, "independent detector must spawn against the live board"

            ready = live_db.parent / f".detector-ready-{tid}-1"
            deadline = time.time() + 5
            while time.time() < deadline and not ready.is_file():
                time.sleep(0.05)
            assert ready.is_file()

            kill_time = time.monotonic()
            os.kill(worker.pid, signal.SIGKILL)
            # Deliberately no worker.wait()/.poll() here -- leave the zombie
            # unreaped, matching the real production shape this bug lived in.

            deadline = time.monotonic() + 8
            live = {"outbox": []}
            while time.monotonic() < deadline:
                live = inspect(live_db)
                if live["outbox"]:
                    break
                time.sleep(0.1)
            detected_after = time.monotonic() - kill_time
            assert live["outbox"], f"no incident detected within 8s (got {live}); zombie-detection regression"
            assert live["outbox"][0]["cause"] == "worker_lost"
            assert detected_after < 8, (
                f"detection took {detected_after:.1f}s -- the whole point of the independent "
                "detector is sub-3s detection; this must not silently degrade to a slow sweep"
            )
        finally:
            try:
                os.waitpid(worker.pid, 0)
            except ChildProcessError:
                pass
    finally:
        conn.close()
