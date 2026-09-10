"""MEDIC's on-demand historical audit report (ECO-2026-000074, 2026-09-10).

VooDoo's own direct request, distinct from the weekly per-agent report (which covers OTHER
agents' performance/cost): a genuine historical view of MEDIC's OWN accuracy and behavior over
time -- how many incidents, how many were real actionable work vs. blocked/governance-attention
noise, how quickly things actually got resolved, whether Tier 0 delivery itself has been
reliable. Explicitly called out as "not the weekly report" and "pulled on demand... not on a
schedule" -- this is a plain, directly-callable function, not a cron job.

Made mandatory in this exact form because MEDIC is intended for eventual packaging as a feature
other users could adopt: a system that can't show its own real track record over time isn't
something a new user could evaluate trust in, and "trust me" is not an acceptable answer for a
tool making automated recovery decisions.

**Two real prerequisites this report depends on, both true only from 2026-09-10 forward:**
1. ``agent.medic_resolution`` (this same date) -- before it existed, no incident was ever marked
   resolved in production (an independent finding, ORACLE, t_705d2075), so "time to resolution"
   had nothing to compute from. Historical incidents from before that fix stay open forever and
   will always show as "still open" here -- not a bug in this report, an honest reflection of
   real, pre-existing data.
2. The Decision 10 ladder's own tier-progress store, which only gets a real row once an incident
   is actually judged escalation-eligible (mission_silence + a genuine active worker). Used here
   as a real, already-durable proxy for "was this incident real, actionable work, or something
   that only ever needed Tier 0 visibility" -- no new tracking field invented for this; it reuses
   data this build already produces for an unrelated reason.
"""
from __future__ import annotations

import importlib.util
import json
import logging
import statistics
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from agent.medic_incidents import IncidentLedger, default_incident_ledger
from agent.medic_tier_progress import TierProgressStore, default_tier_progress_store

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[1]

# Real tier-progress kinds a mission_silence incident is ever recorded under (agent.medic_ladder's
# own _VALID_TIERS) -- any of these appearing at all means the ladder judged this incident a
# genuine active worker at least once, the real proxy this report uses for "actionable," not a
# new field invented for this report alone.
_ANY_TIER_RECORDED = frozenset({"tier1", "tier1_skipped", "tier2", "tier3", "escalation_required"})


@dataclass(frozen=True)
class AuditSummary:
    window_start: datetime
    window_end: datetime
    total_incidents: int
    incidents_by_trigger_kind: dict
    mission_silence_actionable: int  # reached at least one real ladder tier -- a genuine active worker at some point
    mission_silence_blocked_attention_only: int  # opened, Tier 0-alerted, never escalation-eligible
    resolved_incidents: int
    still_open_incidents: int
    median_time_to_resolution_seconds: Optional[float]
    max_time_to_resolution_seconds: Optional[float]
    tier_distribution: dict  # {"tier2": N, "tier3": N, "escalation_required": N, ...} -- incidents that EVER reached this tier
    voodoo_slack_deliveries_confirmed: int
    voodoo_slack_deliveries_failed: int


def _require_aware(name: str, value: Optional[datetime]) -> None:
    """Found by independent review: a naive (no tzinfo) ``window_start``/``window_end`` compared
    directly against ``incident.detected_at`` (always real, UTC-aware) raises a bare, confusing
    ``TypeError: can't compare offset-naive and offset-aware datetimes`` deep inside a list
    comprehension -- not reachable from any current call site today, but this function is
    explicitly meant to be called directly, on demand, by a future caller that DOES parse a
    human-supplied date range. Fails loudly and clearly at the boundary instead, matching this
    whole build's "a confusing failure mode found before it ships is a gap closed, not a
    hypothetical" discipline."""
    if value is not None and value.tzinfo is None:
        raise ValueError(
            f"{name} must be a timezone-aware datetime (got a naive one) -- "
            "compared directly against real, always-UTC-aware incident timestamps."
        )


def collect_audit_summary(
    ledger: IncidentLedger, progress_store: TierProgressStore, *,
    window_start: Optional[datetime] = None, window_end: Optional[datetime] = None,
) -> AuditSummary:
    """Pure aggregation over real, already-durable data -- no new tracking invented, no number
    fabricated. ``window_start``/``window_end`` default to "everything ever recorded" (``None``
    means unbounded on that side) -- a 3-month-later lookback is exactly "give me everything,"
    not a rolling window. Both, if given, must be timezone-aware (see ``_require_aware``).

    Deliberately does NOT catch a corrupt-ledger failure from ``ledger.all()`` itself and degrade
    to a partial/empty result -- ``IncidentLedger``'s own "never silently reconstruct from corrupt
    data" philosophy applies with EXTRA force here: this report exists specifically to be
    trustworthy evidence about MEDIC's own trustworthiness, and a silently-partial summary from
    corrupted source data would be strictly worse than a loud, honest failure. The per-incident
    guards below (tier history, delivery attempts) exist for a genuinely different reason --
    isolating one incident's own read failure from its siblings, not masking whole-ledger
    corruption."""
    _require_aware("window_start", window_start)
    _require_aware("window_end", window_end)
    now = datetime.now(timezone.utc)
    window_end = window_end or now

    all_incidents = ledger.all()
    if window_start is not None:
        all_incidents = [i for i in all_incidents if i.detected_at >= window_start]
    if window_end is not None:
        all_incidents = [i for i in all_incidents if i.detected_at <= window_end]

    by_trigger: dict = {}
    actionable = blocked_attention_only = resolved = still_open = 0
    resolution_seconds: list = []
    tier_distribution: dict = {}
    slack_confirmed = slack_failed = 0

    for incident in all_incidents:
        by_trigger[incident.trigger_kind] = by_trigger.get(incident.trigger_kind, 0) + 1

        if incident.trigger_kind == "mission_silence":
            try:
                history = progress_store.history(incident.incident_id)
            except Exception:
                logger.exception(
                    "medic_audit_report: reading tier history failed for %s", incident.incident_id,
                )
                history = []
            reached_tiers = {step.last_tier for step in history if step.last_tier in _ANY_TIER_RECORDED}
            if reached_tiers:
                actionable += 1
                for tier in reached_tiers:
                    tier_distribution[tier] = tier_distribution.get(tier, 0) + 1
            else:
                blocked_attention_only += 1

        if incident.state == "resolved":
            resolved += 1
            if incident.resolved_at is not None:
                resolution_seconds.append((incident.resolved_at - incident.detected_at).total_seconds())
        else:
            still_open += 1

        try:
            deliveries = ledger.delivery_attempts(incident.incident_id)
        except Exception:
            logger.exception(
                "medic_audit_report: reading delivery attempts failed for %s", incident.incident_id,
            )
            deliveries = []
        # Most recent attempt per recipient -- a retried send's earlier failed attempts must not
        # double-count against an eventually-confirmed delivery. Found by independent review:
        # comparing attempt.attempted_at (caller-supplied wall-clock time, not ledger-assigned)
        # is NOT a safe "most recent" signal -- this exact codebase already treats a backward
        # wall-clock step (an NTP correction) as a real, defended-against hazard elsewhere
        # (agent/medic_ladder.py's own max(0, elapsed) clamp), and a `>` comparison also loses a
        # genuine tie (the earlier-encountered attempt wins arbitrarily). ledger.delivery_attempts()
        # returns entries in real JSONL append order (write order, verified directly against
        # IncidentLedger._delivery_attempts()'s own implementation) -- simply taking the LAST
        # matching entry in that list is the real, ledger-assigned "most recent," independent of
        # any wall-clock value either attempt happens to carry.
        latest_voodoo_attempt = None
        for attempt in deliveries:
            if attempt.recipient != "VooDoo Slack":
                continue
            latest_voodoo_attempt = attempt
        if latest_voodoo_attempt is not None:
            if latest_voodoo_attempt.status == "confirmed":
                slack_confirmed += 1
            else:
                slack_failed += 1

    return AuditSummary(
        window_start=window_start or (min((i.detected_at for i in all_incidents), default=now)),
        window_end=window_end,
        total_incidents=len(all_incidents),
        incidents_by_trigger_kind=by_trigger,
        mission_silence_actionable=actionable,
        mission_silence_blocked_attention_only=blocked_attention_only,
        resolved_incidents=resolved,
        still_open_incidents=still_open,
        median_time_to_resolution_seconds=(
            statistics.median(resolution_seconds) if resolution_seconds else None
        ),
        max_time_to_resolution_seconds=(max(resolution_seconds) if resolution_seconds else None),
        tier_distribution=tier_distribution,
        voodoo_slack_deliveries_confirmed=slack_confirmed,
        voodoo_slack_deliveries_failed=slack_failed,
    )


def _fmt_duration(seconds: Optional[float]) -> str:
    if seconds is None:
        return "N/A -- no resolved incidents yet"
    if seconds < 3600:
        return f"{seconds / 60:.1f} minutes"
    if seconds < 86400:
        return f"{seconds / 3600:.1f} hours"
    return f"{seconds / 86400:.1f} days"


def render_audit_pdf_spec(summary: AuditSummary) -> dict:
    """Pure -- builds the JSON spec ``skills/productivity/pdf/scripts/pdf_create.py::build_pdf``
    consumes. No I/O. Honest about thin data -- a 0/None value is stated plainly ("no resolved
    incidents yet"), never smoothed over or omitted."""
    elements = [
        {"type": "heading", "text": "MEDIC Historical Audit Report", "level": 1},
        {"type": "paragraph", "text": (
            f"Window: {summary.window_start.strftime('%Y-%m-%d')} to "
            f"{summary.window_end.strftime('%Y-%m-%d')} (UTC). Generated on demand, not on a schedule."
        )},
        {"type": "heading", "text": "Incident volume", "level": 2},
        {"type": "paragraph", "text": f"Total incidents recorded: {summary.total_incidents}"},
    ]
    if summary.incidents_by_trigger_kind:
        for kind, count in sorted(summary.incidents_by_trigger_kind.items()):
            elements.append({"type": "paragraph", "text": f"{kind}: {count}"})
    else:
        elements.append({"type": "paragraph", "text": "No incidents recorded in this window."})

    elements += [
        {"type": "heading", "text": "Real work vs. blocked/governance-attention noise", "level": 2},
        {"type": "paragraph", "text": (
            f"Mission-silence incidents that were genuine active workers (reached at least one "
            f"real escalation tier): {summary.mission_silence_actionable}."
        )},
        {"type": "paragraph", "text": (
            f"Mission-silence incidents that were blocked/governance-attention only (surfaced via "
            f"Tier 0, never escalation-eligible): {summary.mission_silence_blocked_attention_only}. "
            "This is the real, direct measure of the alert-fan-out concern the team raised -- "
            "a high number here relative to actionable incidents means MEDIC is spending most of "
            "its alerts on non-actionable noise, not genuine recoveries."
        )},
    ]
    if summary.tier_distribution:
        elements.append({"type": "heading", "text": "Tier distribution (incidents that ever reached each tier)", "level": 2})
        for tier, count in sorted(summary.tier_distribution.items()):
            elements.append({"type": "paragraph", "text": f"{tier}: {count}"})

    elements += [
        {"type": "heading", "text": "Resolution", "level": 2},
        {"type": "paragraph", "text": f"Resolved: {summary.resolved_incidents}   Still open: {summary.still_open_incidents}"},
        {"type": "paragraph", "text": f"Median time to resolution: {_fmt_duration(summary.median_time_to_resolution_seconds)}"},
        {"type": "paragraph", "text": f"Max time to resolution: {_fmt_duration(summary.max_time_to_resolution_seconds)}"},
        {"type": "heading", "text": "Tier 0 Slack delivery reliability", "level": 2},
        {"type": "paragraph", "text": (
            f"Confirmed (independently read back): {summary.voodoo_slack_deliveries_confirmed}   "
            f"Failed/unconfirmed: {summary.voodoo_slack_deliveries_failed}"
        )},
    ]
    return {"title": "MEDIC Historical Audit Report", "author": "MEDIC", "elements": elements}


def _load_build_pdf():
    script_path = REPO_ROOT / "skills" / "productivity" / "pdf" / "scripts" / "pdf_create.py"
    spec = importlib.util.spec_from_file_location("_medic_audit_report_pdf_create", script_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"could not load pdf_create.py from {script_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.build_pdf


@dataclass(frozen=True)
class AuditReportResult:
    summary: AuditSummary
    json_path: Path
    pdf_path: Optional[Path]
    pdf_error: Optional[str] = None


def build_audit_report(
    *, window_start: Optional[datetime] = None, window_end: Optional[datetime] = None,
    vault_root: Optional[Path] = None, ledger: Optional[IncidentLedger] = None,
    progress_store: Optional[TierProgressStore] = None,
) -> Optional[AuditReportResult]:
    """Real I/O: aggregates real ledger + tier-progress data, renders, files. ``None`` only when
    the Obsidian vault isn't reachable -- same "best-effort filing, never raises" discipline as
    ``agent.medic_report.file_report``/``agent.medic_weekly_report.build_weekly_report``. A PDF
    render failure alone still returns a result (``pdf_path=None``, ``pdf_error`` set) -- the real
    JSON data is always filed regardless."""
    ledger = ledger if ledger is not None else default_incident_ledger()
    progress_store = progress_store if progress_store is not None else default_tier_progress_store()

    summary = collect_audit_summary(ledger, progress_store, window_start=window_start, window_end=window_end)
    spec = render_audit_pdf_spec(summary)

    if vault_root is None:
        from agent.medic_report import obsidian_vault_root
        vault_root = obsidian_vault_root()
    if vault_root is None or not vault_root.is_dir():
        logger.warning("medic_audit_report: Obsidian vault not found; audit report not filed")
        return None

    out_dir = vault_root / "03 Areas" / "MEDIC Responses" / "_audit"
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H%M%S")
    json_path = out_dir / f"{stamp}_audit-report.json"
    json_path.write_text(json.dumps(spec, indent=2, sort_keys=True), encoding="utf-8")

    pdf_path: Optional[Path] = None
    pdf_error: Optional[str] = None
    try:
        build_pdf = _load_build_pdf()
        candidate_pdf_path = out_dir / f"{stamp}_audit-report.pdf"
        return_code = build_pdf(spec, str(candidate_pdf_path))
        if return_code == 0 and candidate_pdf_path.exists():
            pdf_path = candidate_pdf_path
        elif return_code == 2:
            # Same real, reachable failure mode agent.medic_weekly_report already found and
            # documented: pdf_create.py's own build_pdf() catches ImportError internally and
            # returns 2 rather than raising it -- never assume 0/2 are the only codes that can
            # matter, but 2 specifically means reportlab is missing.
            pdf_error = (
                "reportlab is not installed in this environment -- the audit report's real data "
                "was still filed as JSON above; run `uv pip install reportlab` to enable PDF rendering."
            )
            logger.error("medic_audit_report: %s", pdf_error)
        else:
            pdf_error = f"pdf_create.build_pdf returned {return_code!r}"
    except Exception as exc:
        pdf_error = f"PDF rendering failed: {exc}"
        logger.exception("medic_audit_report: PDF rendering failed")

    return AuditReportResult(summary=summary, json_path=json_path, pdf_path=pdf_path, pdf_error=pdf_error)
