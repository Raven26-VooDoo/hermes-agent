"""Durable Decision 10 tier-progression tracking (ECO-2026-000074, 2026-09-10).

Deliberately a SEPARATE store from ``agent.medic_incidents.IncidentLedger`` rather than an
extension to it: the ledger already owns a real, reviewed, shipped state machine for the
NOTIFICATION lifecycle (detected/reported/acknowledged/re_escalated/resolved) -- the Decision 10
TIER ladder (Tier 1 revival -> Tier 2 team paging -> Tier 3 Claude dispatch -> hard-stop
escalation) is a logically distinct concern, and bolting it onto the ledger's own state machine
would risk destabilizing already-independently-reviewed code for no real benefit. Same discipline
as the ledger itself: append-only JSONL, ``fcntl`` advisory locking, reconstructed from scratch on
every read (durable across a gateway restart -- Tier 2->3's own timeout alone is 30 minutes,
Tier 3->escalation is 2 hours, both easily spanning a restart).
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import threading
from typing import Iterator, Optional

from hermes_constants import get_hermes_home

# Real states a tier-progress record can be in. "tier1_skipped" is distinct from "tier1": Tier 1
# genuinely doesn't apply to most trigger kinds (a scope mismatch, per Decision 10's own timeout
# doc -- "skips Tier 1 immediately on scope mismatch, not via timeout"), and that must be
# distinguishable from "Tier 1 was attempted and didn't stabilize it" for an honest eventual report.
_VALID_TIERS = frozenset({"tier1", "tier1_skipped", "tier2", "tier3", "escalation_required"})
_process_lock = threading.Lock()


@dataclass(frozen=True)
class TierProgress:
    incident_id: str
    last_tier: Optional[str] = None
    last_tier_at: Optional[float] = None
    tier2_target: Optional[str] = None


class TierProgressStore:
    """Append-only JSONL, one row of history per state change, reconstructed on every read --
    same shape and locking discipline as ``IncidentLedger``, deliberately, for the same reasons
    (crash-safety: a torn write is never worse than a stale-but-consistent last state)."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.lock_path = self.path.with_suffix(self.path.suffix + ".lock")

    @contextmanager
    def _locked(self) -> Iterator[None]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with _process_lock:
            with open(self.lock_path, "a+b") as lock_handle:
                fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)

    def _append(self, entry: dict) -> None:
        line = json.dumps(entry, sort_keys=True, separators=(",", ":")) + "\n"
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def _entries(self) -> list[dict]:
        if not self.path.exists():
            return []
        entries = []
        with open(self.path, "rb") as handle:
            for line_number, raw in enumerate(handle, start=1):
                try:
                    value = json.loads(raw.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    raise RuntimeError(
                        f"tier progress store corrupt: {self.path}: line {line_number}: {exc}"
                    ) from exc
                if not isinstance(value, dict):
                    raise RuntimeError(
                        f"tier progress store corrupt: {self.path}: line {line_number}: "
                        "entry is not a JSON object"
                    )
                entries.append(value)
        return entries

    def get(self, incident_id: str) -> TierProgress:
        """Never raises for an unknown incident_id -- returns the "nothing attempted yet"
        default, matching a genuinely fresh incident."""
        with self._locked():
            latest: Optional[dict] = None
            for entry in self._entries():
                if entry.get("incident_id") == incident_id:
                    latest = entry
            if latest is None:
                return TierProgress(incident_id=incident_id)
            return TierProgress(
                incident_id=incident_id, last_tier=latest["tier"],
                last_tier_at=latest["at"], tier2_target=latest.get("target"),
            )

    def history(self, incident_id: str) -> list[TierProgress]:
        """Every tier transition recorded for this incident, in order -- for the eventual 5W1H+CAR
        report's own "How" field, which must honestly state the REAL chain of what was actually
        tried (Decision 10's own discipline), not just the current/latest state ``get()`` returns."""
        with self._locked():
            return [
                TierProgress(
                    incident_id=incident_id, last_tier=entry["tier"],
                    last_tier_at=entry["at"], tier2_target=entry.get("target"),
                )
                for entry in self._entries()
                if entry.get("incident_id") == incident_id
            ]

    def record(
        self, incident_id: str, tier: str, *, at: float, target: Optional[str] = None,
    ) -> TierProgress:
        if tier not in _VALID_TIERS:
            raise ValueError(f"invalid tier {tier!r}")
        with self._locked():
            self._append({"incident_id": incident_id, "tier": tier, "at": at, "target": target})
        return TierProgress(incident_id=incident_id, last_tier=tier, last_tier_at=at, tier2_target=target)


def default_tier_progress_store() -> TierProgressStore:
    return TierProgressStore(get_hermes_home() / "medic" / "tier-progress.jsonl")
