"""MEDIC's 5W1H + CAR incident report (Decision 7/8), ECO-2026-000074, 2026-09-10.

Filed to VooDoo's real Obsidian vault at ``03 Areas/MEDIC Responses/<Director>/`` -- an existing,
already-populated real directory (confirmed directly: it contains real reports from a prior,
abandoned MEDIC candidate round, e.g.
``03 Areas/MEDIC Responses/QUALITY/2026-08-28_140207 -- escalation_required -- ....md``). This
module's own format follows that established real precedent (a top-level "MEDIC Decision 7
Incident Report" header, then Outcome/Trigger/Who/What/When/Where/Why/How lines) so a new report
reads consistently with ones VooDoo has already seen, extended with a genuine CAR section
(Decision 8 -- root cause, recommended fix, severity, owner) the old candidate format's own real
files never actually included, despite Decision 8 requiring one paired with every report.

Deliberately does NOT fabricate a root-cause diagnosis or a recommended fix: no MEDIC persona
invocation exists in this build yet (spinning up a real reactive LLM session per incident is real,
separable future work -- the design's own "reactive persona" piece, Milestone 6/7 territory, not
built here). This report is built entirely from REAL, already-durably-recorded structured data
(the incident ledger, the tier-progress store) -- when a field genuinely isn't known without an
LLM diagnosis, it says so honestly, matching the EXACT SAME "no persona assessment was available"
disclosure already used in the real, existing vault reports this format is modeled on.
"""
from __future__ import annotations

import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from agent.medic_incidents import Incident
from agent.medic_tier_progress import TierProgress

logger = logging.getLogger(__name__)

_TIER_DESCRIPTIONS = {
    "tier1": "MEDIC attempted a bounded stabilize action",
    "tier1_skipped": "Tier 1 did not apply to this trigger",
    "tier2": "the team was paged",
    "tier3": "a Claude specialist was dispatched",
    "escalation_required": "escalated to VooDoo -- hard stop, human required",
}

# Severity is derived from real, observable facts (how far the ladder actually got), never
# guessed at -- an incident MEDIC itself resolved is lower severity than one that reached a
# human-required hard stop, by construction, not by diagnosis. "detected" (no tier history at all
# yet) is the actual real no-history outcome render_report produces -- found by independent
# review: the original table only had a `None` key, which agent.medic_ladder/medic_tier_progress
# never actually produce (history() only ever returns real tier strings), so every genuine
# no-history report rendered "Severity: unknown" instead of the clearly-intended "low".
_SEVERITY_BY_LAST_TIER = {
    None: "low",
    "detected": "low",
    "tier1_skipped": "low",
    "tier1": "low",
    "tier2": "medium",
    "tier3": "high",
    "escalation_required": "critical",
}

# Matches OBSIDIAN_VAULT_PATH's own documented per-title-character escaping convention used
# throughout this codebase's other Obsidian-writing code -- forward slash and other filesystem-
# unsafe characters must never reach a real path component. Also strips control characters
# (including NUL) -- found by independent review: a NUL byte reaching Path.mkdir() raises
# ValueError("embedded null byte"), which file_report's own broad except swallows silently.
_UNSAFE_FILENAME_CHARS = re.compile(r'[\x00-\x1f\\/:*?"<>|]')
# Path components that are pure filesystem navigation, not a real name -- found by independent
# review: "..", left unsanitized (the char-strip regex has no reason to touch a bare dot), let a
# caller-supplied `director` value (e.g. a kanban task's own assignee column) resolve one
# directory level OUTSIDE the intended "03 Areas/MEDIC Responses/" tree.
_NAVIGATION_ONLY_COMPONENTS = frozenset({"", ".", ".."})


def obsidian_vault_root() -> Optional[Path]:
    """The real, live vault path -- ``OBSIDIAN_VAULT_PATH`` env var, per this codebase's own
    documented convention (``skills/note-taking/obsidian/SKILL.md``), falling back to
    ``~/Documents/Obsidian Vault`` when unset. ``None`` only when nothing resolves to a real vault
    -- this function never invents or guesses a path that isn't actually there.

    Two real gaps closed here, found by independent review: (1) ``.expanduser()`` -- without it, a
    literal ``~``-prefixed ``OBSIDIAN_VAULT_PATH`` value (a real, plausible way to set an env var)
    resolved to a literal ``./~/...`` path that never exists, silently disabling filing entirely;
    (2) requiring a real ``03 Areas`` subdirectory, not just SOME existing directory -- confirmed
    on this exact install: the bare fallback ``~/Documents/Obsidian Vault`` (missing this
    install's own real ``ULTRON MAC AIR`` vault-name path segment) happens to already exist as an
    unrelated real directory, so a bare ``is_dir()`` check would have silently created a second,
    bogus ``03 Areas/MEDIC Responses/`` tree beside the REAL vault, with every report landing
    somewhere VooDoo would never look, while ``file_report`` reported success.
    """
    raw = os.environ.get("OBSIDIAN_VAULT_PATH", "").strip()
    root = Path(raw).expanduser() if raw else Path.home() / "Documents" / "Obsidian Vault"
    return root if root.is_dir() and (root / "03 Areas").is_dir() else None


def _sanitize_filename_component(value: str) -> str:
    cleaned = _UNSAFE_FILENAME_CHARS.sub("_", value).strip()
    return cleaned if cleaned not in _NAVIGATION_ONLY_COMPONENTS else "unknown"


def report_filename(incident: Incident, outcome: str) -> str:
    """Matches the real, existing naming convention found in the vault:
    ``<detected_at as YYYY-MM-DD_HHMMSS> -- <outcome> -- <short trigger description>.md``, with the
    incident's own short id suffixed -- found by independent review: without it, every incident of
    the SAME trigger kind opened in the SAME second (a real, confirmed shape -- a single
    housekeeping tick can open many `mission_silence` incidents at once, all sharing one
    ``observed_at``) produced an IDENTICAL filename, so `write_text` silently overwrote all but the
    last one -- real report data loss, not a cosmetic collision."""
    stamp = incident.detected_at.astimezone(timezone.utc).strftime("%Y-%m-%d_%H%M%S")
    trigger_label = _sanitize_filename_component(incident.trigger_kind.replace("_", " "))
    short_id = incident.incident_id.rsplit("-", 1)[-1] if "-" in incident.incident_id else incident.incident_id
    return f"{stamp} — {outcome} — {trigger_label} — {short_id}.md"


def render_report(
    incident: Incident, tier_history: list[TierProgress], *, director: Optional[str] = None,
) -> str:
    """Pure, deterministic Markdown text -- no I/O. ``director`` is the filing label (e.g. the
    affected kanban task's own assignee) -- the caller supplies it since this module has no kanban
    dependency of its own; ``"DEFAULT"`` matches the real existing vault convention for "unknown or
    unassigned"."""
    director = director or "DEFAULT"
    outcome = tier_history[-1].last_tier if tier_history else "detected"

    lines = [
        "MEDIC Decision 7 Incident Report",
        f"Outcome: {outcome}",
        f"Trigger: {incident.trigger_kind}",
        f"Who: director {director}; session {incident.session_id}; incident {incident.incident_id}",
        f"What: {incident.trigger_kind} observed via {incident.provenance} (evidence: {incident.evidence_id}).",
        (
            f"When: detected {incident.detected_at.isoformat()}; "
            f"source observed {incident.source_observed_at.isoformat()}; "
            + (f"reported {incident.reported_at.isoformat()}" if incident.reported_at else "reported not yet confirmed")
        ),
        f"Where: session {incident.session_id}; evidence {incident.evidence_id}; provenance {incident.provenance}",
        "Why: root cause not automatically diagnosed -- no persona assessment was available "
        "(mechanical detection only, matching this install's real, current scope).",
    ]

    if tier_history:
        steps = []
        for step in tier_history:
            desc = _TIER_DESCRIPTIONS.get(step.last_tier, step.last_tier)
            when = (
                datetime.fromtimestamp(step.last_tier_at, tz=timezone.utc).isoformat()
                if step.last_tier_at is not None else "unknown time"
            )
            target_note = f" (target: {step.tier2_target})" if step.tier2_target else ""
            steps.append(f"{desc}{target_note} at {when}")
        lines.append("How: " + "; ".join(steps) + ".")
    else:
        lines.append("How: no tier action attempted yet.")

    lines.append("")
    lines.append("Corrective Action Report (CAR)")
    lines.append(f"Severity: {_SEVERITY_BY_LAST_TIER.get(outcome, 'unknown')}")
    last_target = next((step.tier2_target for step in reversed(tier_history) if step.tier2_target), None)
    lines.append(f"Owner: {last_target or 'VooDoo'}")
    lines.append("Root cause: not automatically determined -- requires human or persona review.")
    lines.append("Recommended fix: not automatically determined -- requires human or persona review.")
    lines.append("Data boundary: metadata only; no conversation content included.")
    return "\n".join(lines) + "\n"


def file_report(
    incident: Incident, tier_history: list[TierProgress], *, director: Optional[str] = None,
    vault_root: Optional[Path] = None,
) -> Optional[Path]:
    """Renders and writes the report to the real vault. Returns the written path, or ``None`` if
    the vault isn't reachable (never raises -- filing a report is best-effort, secondary to the
    Tier 0 Slack alert VooDoo actually depends on)."""
    try:
        root = vault_root if vault_root is not None else obsidian_vault_root()
        # Re-verify root.is_dir() even when vault_root was passed explicitly -- an explicit
        # caller-supplied path bypassed obsidian_vault_root()'s own "only a REAL, existing
        # directory" safety check entirely; without this, a misconfigured/nonexistent vault_root
        # would still get mkdir(parents=True)'d into existence below, silently creating a bogus
        # directory tree instead of reporting "vault unreachable" the same way the default
        # resolution path already honestly does.
        if root is None or not root.is_dir():
            logger.warning("medic_report: Obsidian vault not found; report not filed for incident %r", incident.incident_id)
            return None
        outcome = tier_history[-1].last_tier if tier_history else "detected"
        # Render BEFORE creating any directory -- found by independent review: the original
        # order (mkdir, then render+write) meant a rendering failure still left a stray, empty
        # director directory behind.
        text = render_report(incident, tier_history, director=director)
        director_dir = root / "03 Areas" / "MEDIC Responses" / _sanitize_filename_component(director or "DEFAULT")
        director_dir_is_new = not director_dir.is_dir()
        director_dir.mkdir(parents=True, exist_ok=True)
        path = director_dir / report_filename(incident, outcome)
        try:
            path.write_text(text, encoding="utf-8")
        except Exception:
            # Found by independent review: rendering before mkdir only closed the RENDER-failure
            # case -- a write failure (disk full, permissions) still left a stray, empty director
            # directory behind. Only clean up a directory THIS call created (never touch one that
            # already existed, e.g. the real vault's own pre-existing director folders), and only
            # if it's still genuinely empty (rmdir() itself refuses otherwise).
            if director_dir_is_new:
                try:
                    director_dir.rmdir()
                except OSError:
                    pass
            raise
        return path
    except Exception:
        logger.exception("medic_report: failed to file report for incident %r", incident.incident_id)
        return None
