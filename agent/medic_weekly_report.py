"""MEDIC Job 2 -- the weekly per-agent PDF report (ECO-2026-000074, 2026-09-10).

Scope, stated plainly: this builds the concretely-specified, aggregatable piece of Job 2 -- a
per-agent weekly summary (sessions, real cost, tools used, task outcomes, failure/block reasons)
rendered to PDF and filed to the Obsidian vault, registered as a real cron job so it inherits
missed-run recovery for free (``cron.jobs``/``cron.scheduler_provider.fire_overdue_jobs`` already
scans every real cron-store entry -- no bespoke scheduling needed). Two OTHER pieces the plan doc's
own Job 2 description also names -- "mandatory self- and supervisor/team assessment per completed
task" and "weekly capability scouting" -- are deliberately NOT built here: both require actual LLM
judgment (an assessment, a scouting recommendation), which depends on the same not-yet-built
reactive MEDIC persona already flagged as a real, stated gap elsewhere in this build
(``agent.medic_interactivity``'s own module docstring). Logged here plainly as real, separable
future work, not silently dropped or quietly redefined as "done" by this module's existence.

Deliberately data-driven, no LLM involved (matches this whole build's "cheap, deterministic
watcher" architecture) -- every number in the report is a real, directly-queried aggregate over
``sessions``/kanban ``tasks``, never an LLM-generated summary or estimate.

**Real, currently-unresolved environment gap, stated plainly rather than silently worked around:**
PDF rendering depends on ``reportlab`` (the existing ``skills/productivity/pdf`` skill's own
dependency), which is NOT a declared project dependency anywhere in this repo (checked
``pyproject.toml`` directly) -- it's designed to be ``pip install``'d on demand by an agent turn
using the skill interactively, not assumed present for a headless caller like this one.
``uv pip install reportlab`` was run directly against BOTH this install's dev ``.venv`` and its
real production ``venv`` (the one backing the live gateway process, confirmed via its PID's own
command line) so the real, live weekly cron job actually renders a real PDF today -- but this is a
live-environment install, not a declared dependency, and independent review confirmed two REAL,
already-existing mechanisms that would silently wipe it back out: a full reinstall
(``setup-hermes.sh``'s ``rm -rf venv`` + ``uv sync --extra all --locked``) and the SQLite-CVE
runtime-repair flow (``hermes_cli/managed_uv.py``'s candidate-venv cutover), both of which rebuild
``venv`` from ``pyproject.toml`` alone. Routine ``hermes update`` is NOT a risk (it only runs
``uv pip install -e .``, which doesn't prune undeclared packages). Whether to promote
``reportlab`` to a real pinned ``pyproject.toml`` dependency (closing this gap permanently) is a
real call on VooDoo's own shared, pinned dependency manifest, not made unilaterally here --
flagged in the plan doc instead. Until then: rather than silently fail or crash with an unhelpful
traceback if reportlab is ever missing again, ``build_weekly_report`` ALWAYS writes the underlying
report data as a durable JSON spec first (the real deliverable data is never lost even if
rendering fails), then attempts the actual PDF render as a best-effort second step, logging a
clear, actionable error (quoting the exact ``pip``/``uv pip install reportlab`` fix) if it's
unavailable -- found by independent review, this actionable message was originally dead code (see
``_REPORTLAB_MISSING_MESSAGE``'s own comment for the real reason and fix). Whether to add
``reportlab`` as a formal pinned dependency in ``pyproject.toml`` is a real call on VooDoo's own
shared dependency manifest, not made unilaterally here -- flagged in the plan doc instead.
"""
from __future__ import annotations

import importlib.util
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

# The tasks.status values that mean "the worker has stopped actively working on this" -- a REAL
# import of agent.medic_interactivity's own already-independently-reviewed _WORKER_DONE_STATUSES,
# not a re-derived copy. Found by independent review: an earlier version of this module defined
# its OWN {"done"}-only set with "review" left in _STILL_OPEN_STATUSES, while its own docstring
# claimed to be reusing the medic_interactivity convention (which treats "review" as done/
# worker-finished) -- the claim was false, and the practical effect was real: any task currently
# in review was reported as "still open" here, undercounting the report's own core "tasks done"
# metric. Importing the real constant instead of a hand-copied literal also prevents future drift
# between the two modules.
from agent.medic_interactivity import _WORKER_DONE_STATUSES as _DONE_STATUSES

_STILL_OPEN_STATUSES = frozenset({"triage", "todo", "scheduled", "ready", "running"}) - _DONE_STATUSES

_REPORTLAB_MISSING_MESSAGE = (
    "reportlab is not installed in this environment -- the weekly report's real data was still "
    "filed as JSON above; run `uv pip install reportlab` (or `pip install reportlab`) in this "
    "install's Python environment to enable PDF rendering."
)


@dataclass(frozen=True)
class AgentWeeklySummary:
    profile: str
    session_count: int
    total_cost_usd: float
    estimated_cost_session_count: int  # sessions counted via estimated_cost_usd, not actual
    tools_used: tuple = ()
    tasks_done: int = 0
    tasks_blocked: int = 0
    tasks_still_open: int = 0
    failure_reasons: tuple = ()  # deduped, sorted -- real block_kind/last_failure_error values


@dataclass(frozen=True)
class WeeklyReportResult:
    json_path: Path
    pdf_path: Optional[Path]  # None when PDF rendering failed/unavailable -- data is NOT lost, see json_path
    pdf_error: Optional[str] = None


def _profile_key(raw: Any, *, default: str) -> str:
    """``default`` is source-specific ("unknown-session" vs "unknown-task"), not a shared
    "unknown" -- found by independent review: a shared fallback silently merged a profile-less
    session with an unassigned kanban task (a real, reachable case: create_task's own assignee
    defaults to None for unclaimed backlog) into ONE row that reads as a single agent's summary
    but is actually two unrelated pieces of orphaned data."""
    value = str(raw).strip() if raw else ""
    return value or default


def _session_cost(row: Any) -> tuple[float, bool]:
    """``(cost, was_estimated)`` -- prefers the real ``actual_cost_usd``, falls back to
    ``estimated_cost_usd`` only when the actual isn't populated (a genuinely common case for
    providers/billing modes that don't report actuals), ``0.0`` when neither is set. Never
    fabricates a number -- an unavailable cost contributes 0, not a guess."""
    actual = row["actual_cost_usd"] if "actual_cost_usd" in row.keys() else None
    if actual is not None:
        try:
            return float(actual), False
        except (TypeError, ValueError):
            pass
    estimated = row["estimated_cost_usd"] if "estimated_cost_usd" in row.keys() else None
    if estimated is not None:
        try:
            return float(estimated), True
        except (TypeError, ValueError):
            pass
    return 0.0, False


def _session_tools(row: Any) -> set:
    raw = row["tool_names"] if "tool_names" in row.keys() else None
    if not raw:
        return set()
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError, json.JSONDecodeError):
        return set()
    return {str(t) for t in parsed if isinstance(t, str) and t.strip()} if isinstance(parsed, list) else set()


def collect_weekly_summaries(session_rows: list, task_rows: list) -> list:
    """Pure aggregation, no I/O -- real ``sqlite3.Row``-like objects in (``session_rows`` from
    ``sessions``, ``task_rows`` from kanban ``tasks``), a deterministic, sorted-by-profile list of
    ``AgentWeeklySummary`` out. A profile appearing in only ONE of the two sources (e.g. a director
    with sessions but no completed kanban work this week, or vice versa) still gets a real row --
    never silently dropped for having partial data."""
    by_profile: dict = {}

    def _bucket(profile: str) -> dict:
        return by_profile.setdefault(profile, {
            "session_count": 0, "total_cost_usd": 0.0, "estimated_cost_session_count": 0,
            "tools_used": set(), "tasks_done": 0, "tasks_blocked": 0, "tasks_still_open": 0,
            "failure_reasons": set(),
        })

    for row in session_rows:
        keys = row.keys()
        profile = _profile_key(row["profile_name"] if "profile_name" in keys else None, default="unknown-session")
        bucket = _bucket(profile)
        bucket["session_count"] += 1
        cost, was_estimated = _session_cost(row)
        bucket["total_cost_usd"] += cost
        if was_estimated:
            bucket["estimated_cost_session_count"] += 1
        bucket["tools_used"] |= _session_tools(row)

    for row in task_rows:
        keys = row.keys()
        profile = _profile_key(row["assignee"] if "assignee" in keys else None, default="unknown-task")
        bucket = _bucket(profile)
        status = row["status"] if "status" in keys else None
        # "archived" is deliberately excluded from every bucket -- withdrawn work, not a real
        # weekly outcome (still contributes to failure_reasons below if it has one, same as any
        # other task).
        if status in _DONE_STATUSES:
            bucket["tasks_done"] += 1
        elif status == "blocked":
            bucket["tasks_blocked"] += 1
        elif status in _STILL_OPEN_STATUSES:
            bucket["tasks_still_open"] += 1
        block_kind = row["block_kind"] if "block_kind" in keys else None
        if block_kind:
            bucket["failure_reasons"].add(str(block_kind))
        failure_error = row["last_failure_error"] if "last_failure_error" in keys else None
        if failure_error:
            bucket["failure_reasons"].add(str(failure_error)[:200])  # bounded -- never an unbounded blob

    return [
        AgentWeeklySummary(
            profile=profile, session_count=b["session_count"],
            total_cost_usd=round(b["total_cost_usd"], 4),
            estimated_cost_session_count=b["estimated_cost_session_count"],
            tools_used=tuple(sorted(b["tools_used"])), tasks_done=b["tasks_done"],
            tasks_blocked=b["tasks_blocked"], tasks_still_open=b["tasks_still_open"],
            failure_reasons=tuple(sorted(b["failure_reasons"])),
        )
        for profile, b in sorted(by_profile.items())
    ]


def render_weekly_pdf_spec(summaries: list, *, window_start: datetime, window_end: datetime) -> dict:
    """Pure -- builds the JSON spec ``skills/productivity/pdf/scripts/pdf_create.py::build_pdf``
    consumes. No I/O, no LLM -- every value is a real, already-computed aggregate."""
    elements: list = [
        {"type": "heading", "text": "MEDIC Weekly Report", "level": 1},
        {"type": "paragraph", "text": (
            f"{window_start.astimezone(timezone.utc).strftime('%Y-%m-%d')} to "
            f"{window_end.astimezone(timezone.utc).strftime('%Y-%m-%d')} (UTC)"
        )},
    ]
    if not summaries:
        elements.append({"type": "paragraph", "text": "No agent activity recorded in this window."})
        return {"title": "MEDIC Weekly Report", "author": "MEDIC", "elements": elements}

    for summary in summaries:
        elements.append({"type": "heading", "text": summary.profile, "level": 2})
        cost_note = (
            f"${summary.total_cost_usd:.4f}"
            + (f" ({summary.estimated_cost_session_count} of {summary.session_count} sessions estimated, not actual)"
               if summary.estimated_cost_session_count else "")
        )
        elements.append({"type": "table", "header": True, "rows": [
            ["Metric", "Value"],
            ["Sessions", str(summary.session_count)],
            ["Cost", cost_note],
            ["Tasks done", str(summary.tasks_done)],
            ["Tasks blocked", str(summary.tasks_blocked)],
            ["Tasks still open", str(summary.tasks_still_open)],
            ["Tools used", ", ".join(summary.tools_used) if summary.tools_used else "(none recorded)"],
        ]})
        if summary.failure_reasons:
            elements.append({"type": "paragraph", "text": "Failure/block reasons: " + "; ".join(summary.failure_reasons)})
    return {"title": "MEDIC Weekly Report", "author": "MEDIC", "elements": elements}


def _load_build_pdf():
    """Loads ``build_pdf`` from the existing ``skills/productivity/pdf`` skill by file path
    (never sys.path-polluting the caller's own module namespace -- the skill directory has no
    ``__init__.py`` and isn't a package). This is a genuinely NEW call pattern for that skill
    (verified directly: no other headless, non-agent-turn caller of it exists anywhere in this
    codebase today) -- stated here, not silently presented as an established precedent."""
    script_path = Path(__file__).resolve().parents[1] / "skills" / "productivity" / "pdf" / "scripts" / "pdf_create.py"
    spec = importlib.util.spec_from_file_location("_medic_weekly_report_pdf_create", script_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"could not load pdf_create.py from {script_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.build_pdf


_SESSION_WINDOW_SQL = (
    "SELECT profile_name, actual_cost_usd, estimated_cost_usd, tool_names FROM sessions "
    # Windowed on last_activity_at, not started_at -- found by independent review: this
    # codebase's own "forever-chat" sessions (hermes_state.py's Bot Mode registry,
    # agent/system_prompt.py's own description: "span many days and many compactions") have a
    # started_at fixed at creation, so a started_at-only window silently drops one from EVERY
    # week's report after its first, even while real cost/tool-use keeps accruing on it.
    # last_activity_at >= started_at always, so this strictly captures a superset (fresh
    # this-week sessions AND long-lived sessions touched this week).
    #
    # Stated, not silently glossed-over caveat: actual_cost_usd/estimated_cost_usd are
    # CUMULATIVE running totals for a session's entire lifetime (verified against
    # hermes_state_usage.py's real accumulation SQL), not a per-week slice -- there is no
    # per-week cost breakdown anywhere in this schema. A long-lived session's reported cost is
    # therefore its lifetime total, not just this week's contribution, whenever it appears in
    # more than one week's report. Real per-week cost attribution would need turn-level
    # timestamped cost data (e.g. from session_model_usage/messages), which is a materially
    # larger feature than this report -- not built here.
    "WHERE last_activity_at >= ? AND last_activity_at < ?"
)


def _query_session_rows(window_start: datetime, window_end: datetime, *, session_db: Optional[Any] = None) -> list:
    """``session_db`` is injectable (duck-typed: needs only ``._read_all(sql, params)``, the same
    real ``SessionDB`` method ``gateway/run.py``'s own ``_SessionDBReadProxy`` already relies on
    for MEDIC's housekeeping tick) -- a caller/test can pass a real ``SessionDB`` opened against
    any path directly; the default acquires the current profile's own live ``state.db`` via the
    shared registry, exactly like every other MEDIC read of this table."""
    params = (window_start.timestamp(), window_end.timestamp())
    if session_db is not None:
        return session_db._read_all(_SESSION_WINDOW_SQL, params)
    from hermes_state_registry import acquire, release_or_close

    acquired = acquire()
    try:
        return acquired._read_all(_SESSION_WINDOW_SQL, params)
    finally:
        release_or_close(acquired)


def _query_task_rows(window_start: datetime, window_end: datetime, *, board: Optional[str]) -> list:
    from hermes_cli.kanban_db_connect import connect_closing

    start_epoch, end_epoch = int(window_start.timestamp()), int(window_end.timestamp())
    with connect_closing(board=board) as conn:
        return conn.execute(
            "SELECT assignee, status, block_kind, last_failure_error FROM tasks "
            "WHERE (created_at >= ? AND created_at < ?) OR (completed_at >= ? AND completed_at < ?) "
            # Found by independent review: a task that's been open/blocked since BEFORE this
            # window and stays that way through it (neither created nor completed this week)
            # never appeared under the original two clauses above -- a task stuck for a month
            # would never show as "still open"/"blocked" in any week's report after its creation
            # week, working directly against this report's own stated purpose of surfacing real
            # failure/block reasons. "Currently blocked or still open" is inherently a present-
            # tense question, not a "did it change this week" one, so it's queried as a real
            # current snapshot rather than time-windowed like tasks_done/failure_reasons above.
            "OR status IN ('blocked', 'triage', 'todo', 'scheduled', 'ready', 'running')",
            (start_epoch, end_epoch, start_epoch, end_epoch),
        ).fetchall()


def build_weekly_report(
    *, now: Optional[datetime] = None, window_days: int = 7, vault_root: Optional[Path] = None,
    board: Optional[str] = None, session_db: Optional[Any] = None,
) -> Optional[WeeklyReportResult]:
    """Real I/O: queries real ``sessions``/kanban ``tasks`` for the trailing ``window_days``,
    aggregates, renders, and files. ``None`` only when the Obsidian vault itself isn't reachable
    (the same "best-effort filing, never raises" discipline as ``agent.medic_report.file_report``)
    -- a PDF-render failure alone still returns a result (``pdf_path=None``, ``pdf_error`` set),
    since the underlying JSON data was filed successfully regardless."""
    now = now if now is not None else datetime.now(timezone.utc)
    window_end = now
    window_start = now - timedelta(days=window_days)

    try:
        session_rows = _query_session_rows(window_start, window_end, session_db=session_db)
    except Exception:
        logger.exception("medic_weekly_report: querying sessions failed")
        session_rows = []
    try:
        task_rows = _query_task_rows(window_start, window_end, board=board)
    except Exception:
        logger.exception("medic_weekly_report: querying kanban tasks failed")
        task_rows = []

    summaries = collect_weekly_summaries(session_rows, task_rows)
    spec = render_weekly_pdf_spec(summaries, window_start=window_start, window_end=window_end)

    if vault_root is None:
        from agent.medic_report import obsidian_vault_root
        vault_root = obsidian_vault_root()
    if vault_root is None or not vault_root.is_dir():
        logger.warning("medic_weekly_report: Obsidian vault not found; weekly report not filed")
        return None

    weekly_dir = vault_root / "03 Areas" / "MEDIC Responses" / "_weekly"
    weekly_dir.mkdir(parents=True, exist_ok=True)
    stamp = window_end.astimezone(timezone.utc).strftime("%Y-%m-%d_%H%M%S")
    json_path = weekly_dir / f"{stamp}_weekly-report.json"
    json_path.write_text(json.dumps(spec, indent=2, sort_keys=True), encoding="utf-8")

    pdf_path: Optional[Path] = None
    pdf_error: Optional[str] = None
    try:
        build_pdf = _load_build_pdf()
        candidate_pdf_path = weekly_dir / f"{stamp}_weekly-report.pdf"
        return_code = build_pdf(spec, str(candidate_pdf_path))
        if return_code == 0 and candidate_pdf_path.exists():
            pdf_path = candidate_pdf_path
        elif return_code == 2:
            # Found by independent review: pdf_create.py's own build_pdf() catches ImportError
            # INTERNALLY and returns 2 rather than letting it propagate -- the original version of
            # this function only caught ModuleNotFoundError as an exception, which this real
            # return path never actually raises, making the "actionable" reportlab-missing
            # message dead code that never fired against the real, reachable failure it was
            # written for.
            pdf_error = _REPORTLAB_MISSING_MESSAGE
            logger.error("medic_weekly_report: %s", pdf_error)
        else:
            pdf_error = f"pdf_create.build_pdf returned {return_code!r}"
    except ModuleNotFoundError as exc:
        # A genuinely different case from the one above: _load_build_pdf() itself failing to
        # import pdf_create.py (e.g. the skill's own file moved/missing), not reportlab being
        # unavailable inside a successfully-loaded build_pdf().
        pdf_error = f"could not load the pdf_create skill module ({exc})"
        logger.error("medic_weekly_report: %s", pdf_error)
    except Exception as exc:
        pdf_error = f"PDF rendering failed: {exc}"
        logger.exception("medic_weekly_report: PDF rendering failed")

    return WeeklyReportResult(json_path=json_path, pdf_path=pdf_path, pdf_error=pdf_error)


def run_weekly_report_job() -> str:
    """Entry point for the cron wrapper script (``~/.hermes/scripts/medic_weekly_report.py``) --
    ``no_agent=True`` cron jobs deliver stdout verbatim, so this returns a short, human-readable
    summary line rather than requiring the caller to inspect a return value. Never raises -- a
    genuine failure is reported IN the returned text (still delivered to the cron log) rather than
    crashing the job with an unhandled traceback, matching every other MEDIC entry point's own
    "never let a housekeeping-style job crash silently" discipline."""
    try:
        result = build_weekly_report()
    except Exception as exc:
        logger.exception("medic_weekly_report: run_weekly_report_job failed")
        return f"MEDIC weekly report FAILED: {exc}"
    if result is None:
        return "MEDIC weekly report: Obsidian vault not reachable -- nothing filed this week."
    if result.pdf_path is not None:
        return f"MEDIC weekly report filed: {result.pdf_path}"
    return f"MEDIC weekly report data filed ({result.json_path}); PDF rendering failed: {result.pdf_error}"
