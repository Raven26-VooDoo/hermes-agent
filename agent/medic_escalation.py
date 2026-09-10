"""MEDIC's Decision 10 escalation ladder, Tiers 2 & 3 (ECO-2026-000074 rebuild, 2026-09-09).

VooDoo's own EMS-graded-response direction: MEDIC assesses on scene, stabilizes directly if
within its own bounded scope (Tier 1, ``agent.medic_revival``), calls for backup if the problem is
bigger (Tier 2 -- page the affected agent's own team), and requests a specialist if the team can't
resolve it either (Tier 3 -- dispatch a real Claude-powered worker). Both tiers here use the SAME
underlying mechanism, deliberately: the existing kanban dispatch system already used to spawn every
other worker in this codebase (MEGAMIND, VALIDATOR, TRON, ...) -- no new agent-to-agent messaging
invented. The only difference between Tier 2 and Tier 3 is who the kanban task is assigned to and
which model/provider it's pinned to.

Both tiers create the task with an idempotency key derived from the incident id, so a housekeeping
tick re-observing the same still-open incident does not spam a fresh escalation task every cycle --
the SAME task is returned instead (``create_task``'s own existing idempotency behavior, not
reimplemented here).

Tier 3's dispatched worker is a FRESH kanban worker session, same as any other -- it has no memory
of any specific prior conversation. Its changes still go through the same independent-review gate
as every other fix in this codebase before anything lands; this module only creates the task that
gets a real Claude agent looking at the problem, it does not grant it any different authority than
any other kanban worker already has.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)

# A finished or archived task must never be resurrected/mutated by a later re-escalation on the
# same idempotency key -- that incident already concluded through this task; a NEW incident on the
# same affected task gets a plain idempotent create_task() hit (unchanged, per its own convention),
# never a reassignment of a "done" card (found by independent review: reclaim_first=True against a
# completed task's claim would be a no-op on the lock but still rewrote its assignee/comments as if
# it were still open).
_REASSIGNABLE_STATUSES = frozenset({"triage", "todo", "scheduled", "ready", "running", "blocked", "review"})

# Real, verified provider/model pin for Tier 3 -- matches this install's own actual
# ~/.hermes/profiles/*/config.yaml fallback-chain convention (provider: anthropic,
# model: claude-sonnet-5), not a guessed identifier.
CLAUDE_REVIEW_PROVIDER = "anthropic"
CLAUDE_REVIEW_MODEL = "claude-sonnet-5"

# MEGAMIND is the existing, real, working profile with repo-write tooling and workspace access
# already used for production/build work elsewhere in this codebase -- Tier 3 reuses its profile
# (workspace, toolset, allowlist) and only pins which LLM backend executes it, rather than
# inventing a new profile for this.
CLAUDE_REVIEW_ASSIGNEE = "megamind"


@dataclass(frozen=True)
class EscalationResult:
    task_id: str
    tier: str  # "team" | "claude"
    assignee: Optional[str]  # the REAL, current DB value -- never just an echo of what was requested
    created: bool  # False when an idempotent re-call returned the SAME already-existing task
    reassigned: bool = False  # True when an existing task's assignee was changed to match this call


def _dispatch(
    *, incident_id: str, title: str, briefing: str, assignee: str, tier: str,
    affected_task_id: Optional[str] = None,
    model_override: Optional[str] = None, provider_override: Optional[str] = None,
    board: Optional[str] = None,
) -> EscalationResult:
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing

    idempotency_key = f"medic-{tier}-{incident_id}"
    # connect_closing, not a bare kbc.connect()/with-statement: sqlite3's own context manager only
    # commits/rolls back, it does NOT close the fd -- a long-lived process (this runs inside the
    # gateway's housekeeping loop) leaks file descriptors until "Too many open files" without it
    # (documented real production incident, hermes_cli/kanban_db_connect.py's own #33159 note).
    with connect_closing(board=board) as conn:
        # Inherit the affected task's own project_id, if it has one, so a Tier 3 "fix it directly"
        # worker actually lands in the real repo the incident happened in rather than an empty
        # scratch directory -- found by independent review: without this, create_task's own
        # workspace_kind="scratch" default resolves to a throwaway dir deleted on completion, so
        # "investigate and fix it directly in the repo" was not actually backed by anything.
        # project_source_task_id is ALSO passed (not just project_id): projects.db is per-profile,
        # while the kanban DB is the shared cross-profile bus -- MEDIC's own profile very likely
        # differs from whichever profile originally created the affected task, so a bare
        # project_id would silently fail to resolve in MEDIC's own projects.db and drop the repo
        # link entirely (found by independent review, reproduced with two separate HERMES_HOME
        # profiles). project_source_task_id is create_task's own documented fallback for exactly
        # this case: it recovers the project from the source task's own worktree convention
        # without ever needing to open the creator's projects.db.
        project_id = None
        if affected_task_id:
            row = conn.execute("SELECT project_id FROM tasks WHERE id = ?", (affected_task_id,)).fetchone()
            project_id = row["project_id"] if row else None

        # Compare/store using the SAME normalization create_task()/assign_task() apply internally
        # (_canonical_assignee -> normalize_profile_name) -- comparing the raw argument against the
        # raw DB value let any non-lowercase caller (dashboards/CLI commonly pass title-cased
        # labels) mismatch FOREVER, spamming a reassign + reclaim + briefing comment on every single
        # housekeeping tick even though nothing had actually changed (found by independent review,
        # reproduced: 'TRON' vs stored 'tron' loops indefinitely, each pass reclaiming/SIGTERMing a
        # live worker via reclaim_first=True).
        from hermes_cli.profiles import normalize_profile_name

        canonical_assignee = normalize_profile_name(assignee)

        # create_task() itself already returns an existing non-archived task's id when
        # idempotency_key matches (checked internally, see hermes_cli/kanban_db.py's own
        # idempotency check before its write transaction) -- mirror its exact query shape
        # (status != 'archived', ORDER BY created_at DESC, LIMIT 1) so the two never diverge on
        # which row is "the" existing one when duplicate-key rows exist (found by independent
        # review: the original query had no ORDER BY, so sqlite's unspecified row order could pick
        # a DIFFERENT row than create_task's own idempotency check would).
        existing_row = conn.execute(
            "SELECT id, assignee, status FROM tasks WHERE idempotency_key = ? AND status != 'archived' "
            "ORDER BY created_at DESC LIMIT 1",
            (idempotency_key,),
        ).fetchone()

        # That check alone doesn't cover a real re-paging scenario -- "tron didn't respond,
        # escalate to megamind" -- since the idempotency key has no assignee component: create_task
        # would silently return tron's untouched task, and a caller trusting THIS function's own
        # returned assignee would be lied to about what's actually in the DB (found by independent
        # review, reproduced against a real kanban DB). Detect a genuine mismatch on a still-open
        # task and actually reassign + brief the new target, rather than letting a real "call the
        # next director" request silently no-op. A task that's already `done` is never reassigned
        # here -- see _REASSIGNABLE_STATUSES.
        if (
            existing_row is not None
            and existing_row["status"] in _REASSIGNABLE_STATUSES
            and normalize_profile_name(existing_row["assignee"]) != canonical_assignee
        ):
            reassigned_ok = False
            comment_ok = False
            try:
                reassigned_ok = kb.reassign_task(
                    conn, existing_row["id"], assignee, reclaim_first=True, reason="medic:re-escalate",
                )
            except Exception:
                # A race (the task got archived/completed between our SELECT and this write) must
                # degrade to reporting the real, current DB state below -- never propagate uncaught
                # into the calling housekeeping tick (found by independent review: neither
                # reassign_task's own bool return nor a possible add_comment exception were
                # checked at all in the original version).
                logger.exception(
                    "medic_escalation: reassign of %r to %r failed mid-flight", existing_row["id"], assignee,
                )
            if reassigned_ok:
                try:
                    kb.add_comment(conn, existing_row["id"], "medic", briefing)
                    comment_ok = True
                except Exception:
                    # reassign_task/assign_task commits in ITS OWN write_txn, separate from
                    # add_comment's -- the assignee change is already durable by the time this
                    # runs, so a failure here must not silently report a fully successful
                    # escalation (found by independent review: the assignee-only success path
                    # let a genuine partial failure -- new director assigned, but with zero
                    # briefing context -- report as though nothing went wrong).
                    logger.exception(
                        "medic_escalation: briefing comment for %r failed after a real reassign to %r",
                        existing_row["id"], assignee,
                    )
            # Never trust the requested value or reassign_task's own boolean as ground truth -- a
            # fresh, independent read is the only thing that determines what's actually reported.
            final_row = conn.execute(
                "SELECT assignee FROM tasks WHERE id = ?", (existing_row["id"],)
            ).fetchone()
            real_assignee = final_row["assignee"] if final_row else None
            return EscalationResult(
                task_id=existing_row["id"], tier=tier, assignee=real_assignee, created=False,
                reassigned=reassigned_ok and comment_ok and real_assignee == canonical_assignee,
            )

        task_id = kb.create_task(
            conn, title=title, body=briefing, assignee=assignee,
            created_by="medic", idempotency_key=idempotency_key,
            model_override=model_override, provider_override=provider_override,
            project_id=project_id, project_source_task_id=affected_task_id, board=board,
        )
        # Same discipline as the reassignment branch: report the real, freshly-read DB value, never
        # an echo of the requested assignee (which create_task() silently leaves untouched on an
        # idempotent hit against an existing -- including `done` -- task).
        final_row = conn.execute("SELECT assignee FROM tasks WHERE id = ?", (task_id,)).fetchone()
        real_assignee = final_row["assignee"] if final_row else None
        return EscalationResult(task_id=task_id, tier=tier, assignee=real_assignee, created=existing_row is None)


def page_team(
    *, incident_id: str, affected_task_id: str, briefing: str, assignee: str, board: Optional[str] = None,
) -> EscalationResult:
    """Tier 2 -- call for backup. Opens a real kanban task for the affected agent's own team,
    carrying the diagnostic briefing MEDIC already gathered so whoever responds doesn't start cold.

    ``assignee`` is the resolved "next director in chain" -- deliberately a required parameter,
    not resolved inside this function. No verified, concrete director-succession ordering exists
    yet anywhere in this codebase (flagged explicitly in the plan doc, not assumed); the caller
    supplies the target rather than this module silently guessing at an org chart.
    """
    return _dispatch(
        incident_id=incident_id,
        title=f"MEDIC — incident on {affected_task_id} needs a hand (Tier 2)",
        briefing=briefing, assignee=assignee, tier="team",
        affected_task_id=affected_task_id, board=board,
    )


def request_claude_review(
    *, incident_id: str, affected_task_id: str, briefing: str, board: Optional[str] = None,
) -> EscalationResult:
    """Tier 3 -- request the specialist. The team couldn't resolve it; dispatch a real
    Claude-powered worker (same kanban mechanism, model/provider pinned to Anthropic/Claude
    instead of a Hermes director's own default model) to investigate and fix it directly."""
    return _dispatch(
        incident_id=incident_id,
        title=f"MEDIC — incident on {affected_task_id} needs a specialist (Tier 3)",
        briefing=briefing, assignee=CLAUDE_REVIEW_ASSIGNEE, tier="claude",
        affected_task_id=affected_task_id,
        model_override=CLAUDE_REVIEW_MODEL, provider_override=CLAUDE_REVIEW_PROVIDER, board=board,
    )


def dispatch_question(
    *, incident_id: str, affected_task_id: str, question: str, reply_ts: str, board: Optional[str] = None,
) -> EscalationResult:
    """A live human question asked on MEDIC's own incident alert thread
    (``agent.medic_interactivity``'s two-way interactivity poller) -- dispatches a real, fresh
    Claude-powered kanban worker to investigate and answer it, reusing the exact same dispatch
    mechanism as Tier 3.

    Keyed by ``(incident_id, reply_ts)`` rather than incident_id alone, deliberately: Tier 2/3's
    own idempotency keys (``medic-team-<id>`` / ``medic-claude-<id>``) must stay reserved for the
    ladder's own single escalation per incident -- a distinct question asked five minutes later
    must dispatch a NEW worker, not silently return whichever task the ladder itself already
    created under its own fixed key.

    ``question`` must already have passed the caller's own real sender-authorization check
    (``agent.medic_interactivity._authorized_replies``) before reaching here -- this function
    itself does not (and cannot) verify who asked. The briefing text below deliberately does NOT
    hardcode a specific name ("VooDoo asked...") -- found by independent adversarial review, the
    original version did, which was a genuine false-attribution risk (the actual sender-
    authorization allowlist can legitimately include more than one real person).
    """
    return _dispatch(
        incident_id=incident_id,
        title=f"MEDIC — question on incident {incident_id}",
        briefing=(
            f"An authorized user asked, on MEDIC's own incident alert thread: {question!r}\n\n"
            f"Investigate incident {incident_id} (affected task {affected_task_id}) and answer "
            "this question directly and concisely. Post your answer as a kanban comment on THIS "
            "task when done -- MEDIC will relay it back to the same Slack thread."
        ),
        assignee=CLAUDE_REVIEW_ASSIGNEE, tier=f"question-{reply_ts}",
        affected_task_id=affected_task_id,
        model_override=CLAUDE_REVIEW_MODEL, provider_override=CLAUDE_REVIEW_PROVIDER, board=board,
    )
