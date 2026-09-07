"""Watch-cap exhaustion must ingest into the live board DB from dispatcher env.

Normal ProcessRegistry construction stays disarmed. A kanban worker already
receives HERMES_KANBAN_TASK / RUN_ID / DB from the dispatcher; that is the
production arming path, not a HOME guess.
"""

from pathlib import Path

from supervision.incident_pipeline import inspect
from tools.process_registry import ProcessRegistry, ProcessSession


def test_watch_disabled_stays_disarmed_without_kanban_env(monkeypatch):
    monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_RUN_ID", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    registry = ProcessRegistry()
    session = ProcessSession(id="proc_disarmed", command="echo")
    registry._emit_watch_disabled(session, suppressed=3, why="lifetime-cap")
    assert registry._supervision_context is None


def test_watch_disabled_ingests_from_dispatcher_env(tmp_path, monkeypatch):
    db_path = tmp_path / "watch-cap.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_KANBAN_TASK", "t_watchcap")
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", "7")
    from hermes_cli import kanban_db as kb
    kb.init_db()

    registry = ProcessRegistry()
    session = ProcessSession(id="proc_cap", command="tail -f log")
    registry._emit_watch_disabled(session, suppressed=8, why="lifetime-cap")

    state = inspect(db_path)
    assert state["outbox"], state
    assert state["outbox"][0]["task_id"] == "t_watchcap"
    assert state["outbox"][0]["cause"] == "watch_disabled"
    assert state["outbox"][0]["run_id"] == "7"
