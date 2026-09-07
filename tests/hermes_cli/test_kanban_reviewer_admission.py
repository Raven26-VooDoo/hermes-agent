"""Native reviewer admission at the real dispatch/claim seam.

Fail-closed: wrong or missing reviewer_actor never claims or spawns.
Authorised dispatcher path still claims. Admission is not weakened for
legacy callers that omit reviewer_actor.
"""

from pathlib import Path

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_dispatch as dispatch


def _task_for_review(conn, tmp_path, reviewer="synthetic-reviewer"):
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    task_id = kb.create_task(
        conn,
        title="synthetic review",
        assignee="synthetic-builder",
        workspace_kind="dir",
        workspace_path=str(workspace),
    )
    implementation = kb.claim_task(conn, task_id, claimer="synthetic-builder")
    assert implementation is not None
    assert kb.request_review(
        conn, task_id, reviewer=reviewer, expected_run_id=implementation.current_run_id,
    )
    return task_id


def _rows(conn, task_id):
    task = conn.execute(
        "SELECT status, claim_lock, worker_pid FROM tasks WHERE id=?", (task_id,),
    ).fetchone()
    runs = conn.execute(
        "SELECT id, status, profile FROM task_runs WHERE task_id=? AND ended_at IS NULL",
        (task_id,),
    ).fetchall()
    return dict(task), [dict(row) for row in runs]


def test_dispatch_rejects_wrong_reviewer_before_claim_or_spawn(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    original = dispatch._profile_exists_fn
    dispatch._profile_exists_fn = lambda: (
        lambda name: name in {"synthetic-reviewer", "synthetic-unauthorised"}
    )
    conn = kbc.connect()
    try:
        task_id = _task_for_review(conn, tmp_path)
        conn.execute("UPDATE tasks SET assignee='synthetic-unauthorised' WHERE id=?", (task_id,))
        conn.commit()
        spawned = []
        result = dispatch.dispatch_once(
            conn, spawn_fn=lambda *args, **kwargs: spawned.append(args),
            max_spawn=1, max_in_progress=10,
        )
        task, runs = _rows(conn, task_id)
        assert result.spawned == []
        assert spawned == []
        assert task["status"] == "review"
        assert task["claim_lock"] is None
        assert runs == []
    finally:
        dispatch._profile_exists_fn = original
        conn.close()


def test_direct_claim_rejects_missing_actor_without_mutation(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    conn = kbc.connect()
    try:
        task_id = _task_for_review(conn, tmp_path)
        assert kb.claim_review_task(conn, task_id, reviewer_actor=None) is None
        task, runs = _rows(conn, task_id)
        assert task["status"] == "review"
        assert task["claim_lock"] is None
        assert runs == []
    finally:
        conn.close()


def test_direct_claim_rejects_wrong_actor_without_mutation(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    conn = kbc.connect()
    try:
        task_id = _task_for_review(conn, tmp_path)
        assert kb.claim_review_task(
            conn, task_id, reviewer_actor="synthetic-unauthorised",
        ) is None
        task, runs = _rows(conn, task_id)
        assert task["status"] == "review"
        assert task["claim_lock"] is None
        assert runs == []
    finally:
        conn.close()


def test_authorised_reviewer_dispatch_claims_and_spawns(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    original = dispatch._profile_exists_fn
    dispatch._profile_exists_fn = lambda: (lambda name: name == "synthetic-reviewer")
    conn = kbc.connect()
    try:
        task_id = _task_for_review(conn, tmp_path)
        spawned = []

        def spawn_fn(task, workspace, board=None):
            spawned.append((task.id, task.assignee))
            return 4242

        result = dispatch.dispatch_once(
            conn, spawn_fn=spawn_fn, max_spawn=1, max_in_progress=10,
        )
        task, runs = _rows(conn, task_id)
        assert len(result.spawned) == 1
        assert spawned == [(task_id, "synthetic-reviewer")]
        assert task["status"] == "running"
        assert task["claim_lock"] is not None
        assert len(runs) == 1
        assert runs[0]["profile"] == "synthetic-reviewer"
    finally:
        dispatch._profile_exists_fn = original
        conn.close()
