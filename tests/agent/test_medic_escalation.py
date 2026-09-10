"""agent.medic_escalation -- Decision 10's Tier 2/3 ladder (ECO-2026-000074 rebuild, 2026-09-09).

Real kanban DB, real create_task -- the same mechanism every other kanban worker in this codebase
is spawned through, not a mock. HERMES_KANBAN_DB + kb.init_db() is the established real-DB test
pattern used throughout this codebase's own kanban test suite.
"""
from __future__ import annotations

from agent.medic_escalation import (
    CLAUDE_REVIEW_ASSIGNEE,
    CLAUDE_REVIEW_MODEL,
    CLAUDE_REVIEW_PROVIDER,
    dispatch_question,
    page_team,
    request_claude_review,
)


def _real_board(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    db_path = tmp_path / "medic-escalation.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    return db_path


def test_page_team_creates_a_real_kanban_task_for_the_given_assignee(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    result = page_team(
        incident_id="medic-inc-1", affected_task_id="t_original", briefing="stale child, no progress for 10min",
        assignee="tron",
    )
    assert result.tier == "team"
    assert result.assignee == "tron"
    assert result.created is True

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute("SELECT assignee, body, status FROM tasks WHERE id = ?", (result.task_id,)).fetchone()
    finally:
        conn.close()
    assert row["assignee"] == "tron"
    assert "stale child" in row["body"]
    assert row["status"] == "ready"  # create_task's real default -- the dispatcher claims it
    # into 'running' once it picks it up; MEDIC just needs the task queued for real work, not parked


def test_request_claude_review_pins_the_real_verified_model_and_provider(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    result = request_claude_review(
        incident_id="medic-inc-2", affected_task_id="t_original", briefing="team could not resolve",
    )
    assert result.tier == "claude"
    assert result.assignee == CLAUDE_REVIEW_ASSIGNEE

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute(
            "SELECT model_override, provider_override FROM tasks WHERE id = ?", (result.task_id,)
        ).fetchone()
    finally:
        conn.close()
    assert row["model_override"] == CLAUDE_REVIEW_MODEL
    assert row["provider_override"] == CLAUDE_REVIEW_PROVIDER


def test_re_paging_the_same_incident_returns_the_same_task_not_a_duplicate(tmp_path, monkeypatch):
    """A housekeeping tick re-observing the same still-open incident must
    not spam a fresh Tier 2 task every cycle."""
    _real_board(tmp_path, monkeypatch)
    first = page_team(
        incident_id="medic-inc-3", affected_task_id="t1", briefing="first briefing", assignee="tron",
    )
    second = page_team(
        incident_id="medic-inc-3", affected_task_id="t1", briefing="a different briefing text", assignee="tron",
    )
    assert first.task_id == second.task_id
    assert first.created is True
    assert second.created is False

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        count = conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE idempotency_key = ?", (f"medic-team-medic-inc-3",)
        ).fetchone()[0]
    finally:
        conn.close()
    assert count == 1


def test_different_tiers_for_the_same_incident_are_independent_tasks(tmp_path, monkeypatch):
    """Tier 2 and Tier 3 for the SAME incident are different idempotency keys
    (medic-team-X vs medic-claude-X) -- escalating from team to Claude must
    create a new task, not collide with or silently replace the team one."""
    _real_board(tmp_path, monkeypatch)
    team_result = page_team(
        incident_id="medic-inc-4", affected_task_id="t1", briefing="call for backup", assignee="tron",
    )
    claude_result = request_claude_review(
        incident_id="medic-inc-4", affected_task_id="t1", briefing="team could not resolve",
    )
    assert team_result.task_id != claude_result.task_id
    assert team_result.created is True
    assert claude_result.created is True


def test_re_escalating_to_a_different_assignee_actually_reassigns_not_a_silent_no_op(tmp_path, monkeypatch):
    """Found by independent review against a real kanban DB: the idempotency
    key has no assignee component, so "tron didn't respond, page the next
    director" would silently return tron's untouched task while the caller's
    own returned `assignee` field lied about what's actually in the DB. Must
    actually reassign + comment + report the REAL new assignee."""
    _real_board(tmp_path, monkeypatch)
    first = page_team(
        incident_id="medic-inc-5", affected_task_id="t1", briefing="first responder paged", assignee="tron",
    )
    second = page_team(
        incident_id="medic-inc-5", affected_task_id="t1", briefing="escalating to next director in chain",
        assignee="megamind",
    )
    assert second.task_id == first.task_id  # same incident, same tier -> same task, reassigned in place
    assert second.created is False
    assert second.reassigned is True
    assert second.assignee == "megamind"  # the REAL new assignee, not an echo of the first call

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute("SELECT assignee, body FROM tasks WHERE id = ?", (first.task_id,)).fetchone()
        comments = conn.execute(
            "SELECT body FROM task_comments WHERE task_id = ? ORDER BY created_at", (first.task_id,)
        ).fetchall()
    finally:
        conn.close()
    assert row["assignee"] == "megamind"
    assert any("escalating to next director" in c["body"] for c in comments)


def test_re_paging_the_same_assignee_does_not_spuriously_reassign(tmp_path, monkeypatch):
    """The reassignment path must only trigger on a genuine assignee
    mismatch -- a routine re-observation of the same still-open incident by
    the same target must stay a plain idempotent no-op (reassigned=False)."""
    _real_board(tmp_path, monkeypatch)
    first = page_team(incident_id="medic-inc-6", affected_task_id="t1", briefing="first", assignee="tron")
    second = page_team(incident_id="medic-inc-6", affected_task_id="t1", briefing="still stuck", assignee="tron")
    assert second.reassigned is False
    assert second.created is False
    assert second.task_id == first.task_id


def test_non_lowercase_assignee_does_not_loop_forever_reassigning_itself(tmp_path, monkeypatch):
    """Found by independent review against a real kanban DB: comparing the
    raw requested assignee against the raw DB value (instead of both through
    the same normalize_profile_name() create_task()/assign_task() already
    apply internally) meant a title-cased caller value like 'TRON' NEVER
    matched the stored lowercase 'tron' -- every single re-observation of the
    same still-open incident spuriously reassigned (reclaiming/SIGTERMing a
    live worker via reclaim_first=True) and spammed a duplicate briefing
    comment, forever. Must resolve to a stable, non-looping no-op."""
    _real_board(tmp_path, monkeypatch)
    first = page_team(incident_id="medic-inc-9", affected_task_id="t1", briefing="b1", assignee="TRON")
    second = page_team(incident_id="medic-inc-9", affected_task_id="t1", briefing="b2 same tick again", assignee="TRON")
    third = page_team(incident_id="medic-inc-9", affected_task_id="t1", briefing="b3 third tick", assignee="TRON")
    assert first.assignee == "tron"  # the real, normalized DB value -- never an echo of 'TRON'
    assert second.reassigned is False
    assert third.reassigned is False
    assert second.task_id == first.task_id == third.task_id

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        comments = conn.execute(
            "SELECT COUNT(*) FROM task_comments WHERE task_id = ?", (first.task_id,)
        ).fetchone()[0]
    finally:
        conn.close()
    assert comments == 0  # no spurious re-briefing on a stable, unchanged assignee


def test_re_escalating_a_done_task_does_not_resurrect_or_mutate_it(tmp_path, monkeypatch):
    """Found by independent review: the reassignment branch filtered only on
    status != 'archived', so re-escalating an incident whose Tier 2 card had
    already been completed (`done`) mutated the finished card's assignee and
    dropped a new comment on it, silently claiming a fresh escalation
    succeeded while paging nobody. A `done` task must never be reassigned by
    a later re-escalation -- that incident already concluded through it."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing

    first = page_team(incident_id="medic-inc-10", affected_task_id="t1", briefing="first", assignee="tron")
    with connect_closing() as conn:
        conn.execute("UPDATE tasks SET status = 'done' WHERE id = ?", (first.task_id,))
        conn.commit()

    second = page_team(
        incident_id="medic-inc-10", affected_task_id="t1", briefing="re-escalating", assignee="megamind",
    )
    assert second.reassigned is False
    assert second.assignee == "tron"  # untouched -- the done task's real, original assignee

    with connect_closing() as conn:
        row = conn.execute("SELECT assignee, status FROM tasks WHERE id = ?", (first.task_id,)).fetchone()
        comment_count = conn.execute(
            "SELECT COUNT(*) FROM task_comments WHERE task_id = ?", (first.task_id,)
        ).fetchone()[0]
    assert row["assignee"] == "tron"
    assert row["status"] == "done"
    assert comment_count == 0


def test_existing_row_lookup_matches_create_tasks_own_ordering(tmp_path, monkeypatch):
    """Found by independent review: the existing-row SELECT had no ORDER BY,
    while idempotency_key has no UNIQUE constraint and create_task()'s own
    idempotency check resolves ties via ORDER BY created_at DESC -- an
    unordered SELECT could diverge and reassign a DIFFERENT row than the one
    create_task() itself would treat as canonical. Must resolve to the same,
    newest row create_task() would pick."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing

    idempotency_key = "medic-team-medic-inc-11"
    with connect_closing() as conn:
        older_id = kb.create_task(
            conn, title="older duplicate", assignee="tron", created_by="test",
            idempotency_key=idempotency_key,
        )
        conn.execute(
            "UPDATE tasks SET created_at = created_at - 1000, idempotency_key = ? WHERE id = ?",
            (idempotency_key, older_id),
        )
        newer_id = kb.create_task(
            conn, title="newer duplicate", assignee="tron", created_by="test",
            idempotency_key=idempotency_key + "-tmp",
        )
        conn.execute("UPDATE tasks SET idempotency_key = ? WHERE id = ?", (idempotency_key, newer_id))
        conn.commit()

    result = page_team(
        incident_id="medic-inc-11", affected_task_id="t1", briefing="escalate", assignee="megamind",
    )
    assert result.task_id == newer_id  # the same row create_task()'s own idempotency check would pick


def test_reassign_failure_degrades_to_reporting_real_state_not_a_crash(tmp_path, monkeypatch):
    """Found by independent review: neither reassign_task()'s own bool
    return nor a possible add_comment() exception were checked at all -- a
    race (the task vanishes/gets archived between the SELECT and the write)
    must degrade to reporting whatever's actually in the DB, never propagate
    an unhandled exception into the calling housekeeping tick."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb

    first = page_team(incident_id="medic-inc-12", affected_task_id="t1", briefing="first", assignee="tron")

    def _boom(*a, **k):
        raise RuntimeError("simulated race: task vanished mid-flight")

    monkeypatch.setattr(kb, "reassign_task", _boom)
    result = page_team(  # must not raise
        incident_id="medic-inc-12", affected_task_id="t1", briefing="escalate", assignee="megamind",
    )
    assert result.reassigned is False
    assert result.task_id == first.task_id
    assert result.assignee == "tron"  # unchanged real state, not a lie about the requested target


def test_reassign_succeeding_but_comment_failing_is_not_reported_as_a_clean_reassign(tmp_path, monkeypatch):
    """Found by a second independent review round: reassign_task()/
    assign_task() commits in ITS OWN write_txn, separate from add_comment()'s
    -- so a real reassign can durably succeed while the briefing comment
    fails right after. The original fix left `reassigned_ok` set the moment
    reassign_task() returned True, before add_comment() ran, so a real
    partial failure (new director assigned, but with ZERO briefing context)
    was reported as a fully successful escalation. Must report
    reassigned=False when the comment fails, even though the DB assignee
    really did change."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb

    first = page_team(incident_id="medic-inc-14", affected_task_id="t1", briefing="first", assignee="tron")

    def _boom(*a, **k):
        raise RuntimeError("simulated failure: comment write blew up after a real reassign")

    monkeypatch.setattr(kb, "add_comment", _boom)
    result = page_team(  # must not raise
        incident_id="medic-inc-14", affected_task_id="t1", briefing="escalating to next director",
        assignee="megamind",
    )
    assert result.reassigned is False  # the comment never landed -- must not claim a clean escalation
    assert result.task_id == first.task_id
    assert result.assignee == "megamind"  # the assignee change itself is real and already durable

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute("SELECT assignee FROM tasks WHERE id = ?", (first.task_id,)).fetchone()
    finally:
        conn.close()
    assert row["assignee"] == "megamind"


def test_escalation_task_inherits_the_affected_tasks_real_project_id(tmp_path, monkeypatch):
    """Found by independent review: without inheriting project_id, a
    dispatched Tier 2/3 worker landed in create_task's own scratch-directory
    default -- an empty throwaway workspace, not the real repo the incident
    actually happened in. A Tier 3 "fix it directly in the repo" briefing
    must be backed by a real workspace pointed at the real project."""
    _real_board(tmp_path, monkeypatch)
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))  # projects.db lives under HERMES_HOME, not the kanban DB path
    from hermes_cli import kanban_db as kb
    from hermes_cli import projects_db as pdb
    from hermes_cli.kanban_db_connect import connect_closing

    with pdb.connect_closing() as pconn:
        project_id = pdb.create_project(pconn, name="Real Repo", folders=[str(tmp_path / "real-repo")])

    with connect_closing() as conn:
        original_task_id = kb.create_task(
            conn, title="original incident task", body="doing real work", assignee="tron",
            created_by="test", project_id=project_id,
        )

    result = request_claude_review(
        incident_id="medic-inc-7", affected_task_id=original_task_id, briefing="team could not resolve",
    )

    with connect_closing() as conn:
        row = conn.execute("SELECT project_id FROM tasks WHERE id = ?", (result.task_id,)).fetchone()
    assert row["project_id"] == project_id


def test_escalation_task_has_no_project_id_when_affected_task_has_none(tmp_path, monkeypatch):
    """No affected task's own project_id to inherit -- must not fabricate
    one or crash, just leave it unset like create_task's own default."""
    _real_board(tmp_path, monkeypatch)
    result = page_team(
        incident_id="medic-inc-8", affected_task_id="t_no_project", briefing="stale child", assignee="tron",
    )
    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute("SELECT project_id FROM tasks WHERE id = ?", (result.task_id,)).fetchone()
    finally:
        conn.close()
    assert row["project_id"] is None


def test_escalation_task_resolves_project_across_profiles_via_source_task_fallback(tmp_path, monkeypatch):
    """Found by independent review: projects.db is per-profile, while the
    kanban DB is the shared cross-profile bus. Passing only project_id
    (which resolves against the CALLING profile's own projects.db) silently
    dropped the repo link whenever MEDIC's own profile differs from whoever
    created the affected task -- exactly the real production shape, since
    MEDIC runs under its own HERMES_HOME. project_source_task_id is
    create_task's own documented cross-profile fallback and must be threaded
    through, not just project_id."""
    creator_home = tmp_path / "creator-profile"
    creator_home.mkdir()
    db_path = tmp_path / "shared-kanban.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_HOME", str(creator_home))
    from hermes_cli import kanban_db as kb
    from hermes_cli import projects_db as pdb
    from hermes_cli.kanban_db_connect import connect_closing

    kb.init_db()
    with pdb.connect_closing() as pconn:
        project_id = pdb.create_project(pconn, name="Real Repo", folders=[str(tmp_path / "real-repo")])
    with connect_closing() as conn:
        original_task_id = kb.create_task(
            conn, title="original incident task", assignee="tron", created_by="test", project_id=project_id,
        )
        original = kb.get_task(conn, original_task_id)
    assert original.workspace_kind == "worktree"  # sanity: the source task's own project resolution actually took

    medic_home = tmp_path / "medic-profile"
    medic_home.mkdir()
    # MEDIC's own profile -- no projects.db entry for project_id here at all.
    monkeypatch.setenv("HERMES_HOME", str(medic_home))

    result = request_claude_review(
        incident_id="medic-inc-13", affected_task_id=original_task_id, briefing="team could not resolve",
    )

    with connect_closing() as conn:
        row = conn.execute(
            "SELECT project_id, workspace_kind, workspace_path FROM tasks WHERE id = ?", (result.task_id,)
        ).fetchone()
    assert row["project_id"] == project_id
    assert row["workspace_kind"] == "worktree"
    assert row["workspace_path"] is not None


def test_claude_review_task_gets_a_real_repo_capable_assignee_profile(tmp_path, monkeypatch):
    """Tier 3 reuses an existing, real, working profile (repo-write tooling
    already proven elsewhere) rather than a profile invented for this --
    confirmed the assignee is a real profile directory on disk, not a
    fabricated name."""
    import os
    home = os.path.expanduser(f"~/.hermes/profiles/{CLAUDE_REVIEW_ASSIGNEE}")
    assert os.path.isdir(home), f"expected a real profile directory at {home}"


# ── dispatch_question: agent.medic_interactivity's own dispatch primitive ──

def test_dispatch_question_creates_a_real_claude_task_carrying_the_question(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    result = dispatch_question(
        incident_id="medic-inc-q1", affected_task_id="t_original",
        question="what's actually stuck here?", reply_ts="1700000000.000100",
    )
    assert result.tier == "question-1700000000.000100"
    assert result.assignee == CLAUDE_REVIEW_ASSIGNEE
    assert result.created is True

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute(
            "SELECT assignee, body, idempotency_key FROM tasks WHERE id = ?", (result.task_id,)
        ).fetchone()
    finally:
        conn.close()
    assert row["assignee"] == CLAUDE_REVIEW_ASSIGNEE
    assert "what's actually stuck here?" in row["body"]
    assert row["idempotency_key"] == "medic-question-1700000000.000100-medic-inc-q1"


def test_dispatch_question_pins_the_same_real_claude_model_and_provider_as_tier3(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    result = dispatch_question(
        incident_id="medic-inc-q2", affected_task_id="t_original",
        question="status?", reply_ts="1700000001.000100",
    )
    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute(
            "SELECT model_override, provider_override FROM tasks WHERE id = ?", (result.task_id,)
        ).fetchone()
    finally:
        conn.close()
    assert row["model_override"] == CLAUDE_REVIEW_MODEL
    assert row["provider_override"] == CLAUDE_REVIEW_PROVIDER


def test_dispatch_question_two_distinct_replies_dispatch_two_distinct_tasks(tmp_path, monkeypatch):
    """The whole point of keying on reply_ts, not just incident_id: a second,
    later question about the SAME incident must never silently collapse into
    the first question's already-existing (and possibly already-answered)
    task."""
    _real_board(tmp_path, monkeypatch)
    first = dispatch_question(
        incident_id="medic-inc-q3", affected_task_id="t_original",
        question="first question", reply_ts="1700000002.000100",
    )
    second = dispatch_question(
        incident_id="medic-inc-q3", affected_task_id="t_original",
        question="second question", reply_ts="1700000003.000200",
    )
    assert first.task_id != second.task_id


def test_dispatch_question_same_reply_replayed_is_idempotent(tmp_path, monkeypatch):
    """A housekeeping tick re-observing the exact same reply_ts (e.g. a
    retry after a partial failure) must not spam a duplicate worker."""
    _real_board(tmp_path, monkeypatch)
    first = dispatch_question(
        incident_id="medic-inc-q4", affected_task_id="t_original",
        question="same question", reply_ts="1700000004.000100",
    )
    second = dispatch_question(
        incident_id="medic-inc-q4", affected_task_id="t_original",
        question="same question", reply_ts="1700000004.000100",
    )
    assert first.task_id == second.task_id
    assert second.created is False


def test_dispatch_question_never_collides_with_tier2_or_tier3s_own_idempotency_key(tmp_path, monkeypatch):
    """dispatch_question and request_claude_review/page_team must be able to
    coexist for the SAME incident_id without one silently returning the
    other's task."""
    _real_board(tmp_path, monkeypatch)
    tier3 = request_claude_review(
        incident_id="medic-inc-q5", affected_task_id="t_original", briefing="team could not resolve",
    )
    question = dispatch_question(
        incident_id="medic-inc-q5", affected_task_id="t_original",
        question="separate live question", reply_ts="1700000005.000100",
    )
    assert tier3.task_id != question.task_id
