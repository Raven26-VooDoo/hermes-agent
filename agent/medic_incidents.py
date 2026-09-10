"""Durable, immutable-identity MEDIC incident ledger.

The ledger is metadata-only and append-only.  It owns incident identity,
per-trigger de-duplication, confirmation, lifecycle, retry cadence, and restart
reconstruction; it performs no treatment or notification itself.

Rebuild note (2026-09-09): the ``lease_expiry``/``lease_discrepancy`` trigger
kinds present in the prior candidate lineage are deliberately not carried
forward here. That ground -- a kanban task's worker/observer going
unresponsive -- is now owned by the already-live ``supervision/`` package
(direct OS-process-death detection, proven materially faster and more precise
than inferring staleness from a lease timestamp). MEDIC's own job, per the
locked design's own stated origin, is watching what nothing else watches:
ULTRON's own top-level session (``heartbeat_loss``, kept below) and this
system's own guardrail/process-liveness signals -- not re-deriving kanban
worker health a second, uncoordinated way.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import threading
from typing import Iterator, Optional
from uuid import uuid4

from agent.medic_pulse import DEFAULT_MISSED_CYCLES_THRESHOLD
from hermes_constants import get_hermes_home

logger = logging.getLogger(__name__)


_ALLOWED_STATES = {
    "detected": {"reported", "resolved"},
    "reported": {"acknowledged", "re_escalated", "resolved"},
    "acknowledged": {"re_escalated", "resolved"},
    "re_escalated": {"acknowledged", "re_escalated", "resolved"},
    "resolved": set(),
}
_TIMESTAMP_FIELDS = {
    "reported": "reported_at",
    "acknowledged": "acknowledged_at",
    "re_escalated": "re_escalated_at",
    "resolved": "resolved_at",
}
_MAX_BACKOFF_SECONDS = 30 * 60
MANDATORY_RECIPIENTS = ("team", "ULTRON", "VooDoo Slack")
_SAFE_LEDGER_VALUE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/+ -]{0,191}$")
_SENSITIVE_LEDGER_VALUE = re.compile(
    r"(?i)(?:\bBearer\s+|\bsk-[A-Za-z0-9_-]{12,}|@|<\/?(?:system|prompt|transcript))"
)
_process_lock = threading.Lock()


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("incident timestamps must be timezone-aware")
    return value.astimezone(timezone.utc)


def _encode(value: datetime) -> str:
    return _utc(value).isoformat().replace("+00:00", "Z")


def _decode(value: Optional[str]) -> Optional[datetime]:
    if value is None:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _decode_required(value: str) -> datetime:
    decoded = _decode(value)
    if decoded is None:
        raise ValueError("required incident timestamp is missing")
    return decoded


@dataclass(frozen=True)
class TriggerObservation:
    kind: str
    provenance: str
    evidence_id: str
    treatment_authority: str
    requires_confirmation: bool = False
    source_observed_at: Optional[datetime] = None

    def __post_init__(self) -> None:
        for field in ("kind", "provenance", "evidence_id", "treatment_authority"):
            value = str(getattr(self, field)).strip()
            if not value:
                raise ValueError(f"{field} is required")
            if (
                not _SAFE_LEDGER_VALUE.fullmatch(value)
                or _SENSITIVE_LEDGER_VALUE.search(value)
            ):
                raise ValueError(f"unsafe {field}")
        if self.source_observed_at is not None:
            object.__setattr__(self, "source_observed_at", _utc(self.source_observed_at))


@dataclass(frozen=True)
class Incident:
    incident_id: str
    session_id: str
    trigger_kind: str
    provenance: str
    evidence_id: str
    treatment_authority: str
    confirmation_count: int
    state: str
    source_observed_at: datetime
    detected_at: datetime
    reported_at: Optional[datetime] = None
    acknowledged_at: Optional[datetime] = None
    re_escalated_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    attempts: int = 0
    next_attempt_at: Optional[datetime] = None


@dataclass(frozen=True)
class Attempt:
    incident_id: str
    attempt: int
    idempotency_key: str
    attempted_at: datetime
    success: bool
    error_code: Optional[str]


@dataclass(frozen=True)
class DeliveryAttempt:
    incident_id: str
    recipient: str
    attempt: int
    attempted_at: datetime
    provider_message_id: Optional[str]
    text_sha256: str
    readback_sha256: Optional[str]
    status: str
    error_code: Optional[str]


@dataclass(frozen=True)
class Acknowledgement:
    incident_id: str
    recipient: str
    operator: str
    source: str
    acknowledged_at: datetime


@dataclass(frozen=True)
class RecoveryEvidence:
    incident_id: str
    evidence_kind: str
    evidence_id: str
    observed_at: datetime


_RECOVERY_EVIDENCE_BY_TRIGGER = {
    "tool_guardrail": {"operator_disposition"},
    "stale_child": {"native_interruption_and_fresh_pulse"},
    "process_loss": {"fresh_process_identity"},
    "heartbeat_loss": {"fresh_healthy_pulse"},
    "mission_silence": {"fresh_task_comment"},
}


def _require_safe(name: str, value: str) -> str:
    value = str(value).strip()
    if not value or not _SAFE_LEDGER_VALUE.fullmatch(value) or _SENSITIVE_LEDGER_VALUE.search(value):
        raise ValueError(f"unsafe {name}")
    return value


def observations_from_snapshot(
    session_id: str, snapshot: object, events: list[dict]
) -> list[TriggerObservation]:
    """Map every active trigger to authoritative metadata provenance."""
    observations: list[TriggerObservation] = []
    def source_time(event: Optional[dict]) -> Optional[datetime]:
        raw = (event or {}).get("ts") or (event or {}).get("timestamp")
        if raw is None:
            return None
        if (
            isinstance(raw, (int, float))
            or (event or {}).get("clock") == "unix-epoch-seconds-utc"
        ):
            return datetime.fromtimestamp(float(raw), tz=timezone.utc)
        return _decode_required(str(raw))
    guardrail_events = [entry for entry in events if entry.get("kind") == "tool_guardrail_halt"]
    if getattr(snapshot, "tool_guardrail_block", False):
        # Built from the fields agent.medic_signals.record_tool_guardrail_halt actually writes
        # (tool_name/code) -- not "site"/"event_id", which that recorder has never produced.
        # Reading fields the writer doesn't emit isn't just dead code: every guardrail halt then
        # fell back to the same generic evidence_id regardless of which tool or failure class
        # triggered it, so a second, genuinely different halt on the same session silently
        # collapsed into whatever guardrail incident was already open instead of being its own
        # observation (found by independent review). tool_name+code is the real dimension two
        # distinct guardrail triggers differ on, so it's what makes them distinct incidents here.
        #
        # Iterate EVERY guardrail event in this batch, not just one (found by a second independent
        # review round, once a real caller started passing more than one event per call): the
        # original version picked a single "the" guardrail event via a kind-keyed dict, so two
        # DIFFERENT halts (different tool, different code) arriving in the same tick silently
        # collapsed into one observation -- and since the caller advances its own read cursor past
        # every event in the batch regardless, the dropped one was gone for good, not merely
        # deferred to the next tick.
        seen_pairs: set[tuple[str, str]] = set()
        emitted_any = False
        for guardrail in guardrail_events:
            tool_name = str(guardrail.get("tool_name") or "")
            code = str(guardrail.get("code") or "")
            pair = (tool_name, code)
            if pair in seen_pairs:
                continue
            seen_pairs.add(pair)
            if tool_name or code:
                evidence_id = f"{session_id}:guardrail:{tool_name or 'unknown-tool'}:{code or 'unknown-code'}"
                provenance = f"agent.tool_guardrails:{tool_name or 'decision-consumption'}"
            else:
                evidence_id = f"{session_id}:guardrail"
                provenance = "agent.tool_guardrails:decision-consumption"
            try:
                observations.append(TriggerObservation(
                    "tool_guardrail", provenance, evidence_id,
                    "report-only:no-process-action", source_observed_at=source_time(guardrail),
                ))
            except Exception:
                # Found by a second independent review round: without this, ONE unsafe event in
                # the batch (an unsafe tool_name/code TriggerObservation's own validation rejects,
                # or a malformed `ts` -- source_time()'s datetime.fromtimestamp() can raise
                # OverflowError/OSError for an out-of-range epoch value, not just ValueError, found
                # by a THIRD independent review round after the first attempt here only caught
                # ValueError) raised out of the WHOLE function, not just this one event -- aborting
                # every sibling guardrail observation in the batch AND the heartbeat_loss/
                # mission_silence branches below for the SAME identity, even though those have
                # nothing to do with the bad event. A real caller's batch-level cursor advance made
                # the good, discarded observations unrecoverable, exactly the failure this loop
                # exists to prevent for the multi-event case. Broad `except Exception`, matching
                # Phase 1/3's own guards in gateway.medic_watcher -- this is a single untrusted
                # event dict from a best-effort JSONL log, not a place to enumerate exception types.
                logger.warning(
                    "medic_incidents: dropping unsafe guardrail event for %r (tool=%r code=%r)",
                    session_id, tool_name, code,
                )
                continue
            emitted_any = True
        if not emitted_any:
            # Defensive fallback (no event data available at all) -- still a valid, if generic,
            # observation rather than silently producing nothing for a real triggered signal.
            observations.append(TriggerObservation(
                "tool_guardrail", "agent.tool_guardrails:decision-consumption",
                f"{session_id}:guardrail", "report-only:no-process-action",
            ))
    if getattr(snapshot, "child_stale", False):
        observations.append(TriggerObservation(
            "stale_child", "kanban.child.updated_at+dispatch_stale_timeout",
            f"{session_id}:stale-child", "report-only:no-process-action", True,
        ))
    if not getattr(snapshot, "process_alive", True):
        observations.append(TriggerObservation(
            "process_loss", "hermes.dashboard:pid-start-owner-probe",
            f"{session_id}:process-loss", "report-only:no-process-action",
        ))
    if (not getattr(snapshot, "heartbeat_ok", True)
            # DEFAULT_MISSED_CYCLES_THRESHOLD, not a hardcoded 3 -- found by independent review:
            # is_911() gates on the SAME agent.medic_pulse constant, and a literal here would
            # silently desync from it the moment that constant is ever tuned (it's documented as a
            # tuning parameter). Desynced, a caller could see is_911() return True while this
            # function still returns [] for the same snapshot -- a silent no-op incident.
            and int(getattr(snapshot, "missed_heartbeat_cycles", 0)) >= DEFAULT_MISSED_CYCLES_THRESHOLD):
        heartbeat_source = getattr(snapshot, "heartbeat_source_observed_at", None)
        observations.append(TriggerObservation(
            "heartbeat_loss", "hermes_state.sessions.last_active",
            f"{session_id}:heartbeat-loss", "report-only:no-process-action",
            source_observed_at=(
                datetime.fromtimestamp(float(heartbeat_source), tz=timezone.utc)
                if heartbeat_source is not None else None
            ),
        ))
    if getattr(snapshot, "mission_silent", False):
        # VooDoo's own direct correction, 2026-09-09: a delegated kanban task going silent for
        # hours is the actual primary Job 1 signal -- distinct from heartbeat_loss (a SESSION's own
        # liveness) and stale_child (a specific process). ``session_id`` here is the task_id: the
        # ledger's own identity key is a generic string, not necessarily a real agent session, and
        # a silently-stuck task is exactly as much an incident subject as a session is.
        silence_source = getattr(snapshot, "heartbeat_source_observed_at", None)
        observations.append(TriggerObservation(
            "mission_silence", "kanban.task_comments.created_at+silence_timeout",
            f"{session_id}:mission-silence", "report-only:no-process-action",
            source_observed_at=(
                datetime.fromtimestamp(float(silence_source), tz=timezone.utc)
                if silence_source is not None else None
            ),
        ))
    return observations


def incident_retry_due(incident: Incident, now: datetime) -> bool:
    """True only when a failed durable attempt has reached its retry time."""
    now = _utc(now)
    return (
        incident.state != "resolved"
        and incident.attempts > 0
        and incident.next_attempt_at is not None
        and now >= incident.next_attempt_at
    )


class IncidentLedger:
    """Append-only JSONL ledger with process and advisory file locking."""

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
        handle = open(self.path, "rb")
        with handle:
            for line_number, raw in enumerate(handle, start=1):
                try:
                    value = json.loads(raw.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    raise RuntimeError(
                        f"incident ledger corrupt: {self.path}: line {line_number}: {exc}"
                    ) from exc
                if not isinstance(value, dict):
                    raise RuntimeError(
                        f"incident ledger corrupt: {self.path}: line {line_number}: "
                        "entry is not a JSON object"
                    )
                entries.append(value)
        return entries

    def _states(self) -> tuple[dict[str, Incident], dict[tuple[str, str, str], int]]:
        incidents: dict[str, Incident] = {}
        confirmations: dict[tuple[str, str, str], int] = {}
        for entry in self._entries():
            kind = entry.get("ledger_event")
            if kind == "observation":
                key = (entry["session_id"], entry["trigger_kind"], entry["evidence_id"])
                confirmations[key] = confirmations.get(key, 0) + 1
            elif kind == "opened":
                incidents[entry["incident_id"]] = Incident(
                    incident_id=entry["incident_id"],
                    session_id=entry["session_id"],
                    trigger_kind=entry["trigger_kind"],
                    provenance=entry["provenance"],
                    evidence_id=entry["evidence_id"],
                    treatment_authority=entry["treatment_authority"],
                    confirmation_count=int(entry["confirmation_count"]),
                    state="detected",
                    source_observed_at=_decode_required(
                        entry.get("source_observed_at") or entry["occurred_at"]
                    ),
                    detected_at=_decode(entry["occurred_at"]),
                )
            elif kind == "transition" and entry.get("incident_id") in incidents:
                old = incidents[entry["incident_id"]]
                timestamp_field = _TIMESTAMP_FIELDS[entry["state"]]
                values = dict(old.__dict__)
                values["state"] = entry["state"]
                values[timestamp_field] = _decode(entry["occurred_at"])
                incidents[old.incident_id] = Incident(**values)
            elif kind == "attempt" and entry.get("incident_id") in incidents:
                old = incidents[entry["incident_id"]]
                values = dict(old.__dict__)
                values["attempts"] = int(entry["attempt"])
                values["next_attempt_at"] = _decode(entry.get("next_attempt_at"))
                incidents[old.incident_id] = Incident(**values)
        return incidents, confirmations

    def observe(
        self,
        session_id: str,
        trigger: TriggerObservation,
        *,
        observed_at: datetime,
    ) -> Optional[Incident]:
        observed_at = _utc(observed_at)
        with self._locked():
            incidents, confirmations = self._states()
            active = next(
                (
                    item
                    for item in incidents.values()
                    if item.state != "resolved"
                    and item.session_id == session_id
                    and item.trigger_kind == trigger.kind
                    and item.evidence_id == trigger.evidence_id
                ),
                None,
            )
            if active is not None:
                return active
            key = (session_id, trigger.kind, trigger.evidence_id)
            count = confirmations.get(key, 0) + 1
            self._append({
                "ledger_event": "observation",
                "session_id": session_id,
                "trigger_kind": trigger.kind,
                "evidence_id": trigger.evidence_id,
                "occurred_at": _encode(observed_at),
            })
            if trigger.requires_confirmation and count < 2:
                return None
            incident_id = f"medic-{uuid4()}"
            self._append({
                "ledger_event": "opened",
                "incident_id": incident_id,
                "session_id": session_id,
                "trigger_kind": trigger.kind,
                "provenance": trigger.provenance,
                "evidence_id": trigger.evidence_id,
                "treatment_authority": trigger.treatment_authority,
                "confirmation_count": count,
                "source_observed_at": _encode(trigger.source_observed_at or observed_at),
                "occurred_at": _encode(observed_at),
            })
            return self._states()[0][incident_id]

    def transition(self, incident_id: str, state: str, *, occurred_at: datetime) -> Incident:
        occurred_at = _utc(occurred_at)
        with self._locked():
            incidents, _ = self._states()
            current = incidents.get(incident_id)
            if current is None:
                raise KeyError(incident_id)
            if state not in _ALLOWED_STATES[current.state]:
                raise ValueError(f"invalid incident transition {current.state!r} -> {state!r}")
            self._append({
                "ledger_event": "transition",
                "incident_id": incident_id,
                "state": state,
                "occurred_at": _encode(occurred_at),
            })
            return self._states()[0][incident_id]

    def record_attempt(
        self,
        incident_id: str,
        *,
        success: bool,
        attempted_at: datetime,
        error_code: Optional[str] = None,
    ) -> Attempt:
        attempted_at = _utc(attempted_at)
        with self._locked():
            incidents, _ = self._states()
            current = incidents.get(incident_id)
            if current is None:
                raise KeyError(incident_id)
            attempt = current.attempts + 1
            next_at = None
            if not success:
                delay = min(_MAX_BACKOFF_SECONDS, 60 * (2 ** (attempt - 1)))
                next_at = attempted_at + timedelta(seconds=delay)
            idempotency_key = f"medic:{incident_id}:notify"
            self._append({
                "ledger_event": "attempt",
                "incident_id": incident_id,
                "attempt": attempt,
                "idempotency_key": idempotency_key,
                "attempted_at": _encode(attempted_at),
                "success": bool(success),
                "error_code": error_code,
                "next_attempt_at": _encode(next_at) if next_at else None,
            })
            return Attempt(
                incident_id=incident_id,
                attempt=attempt,
                idempotency_key=idempotency_key,
                attempted_at=attempted_at,
                success=bool(success),
                error_code=error_code,
            )

    def _delivery_attempts(self, incident_id: str) -> list[DeliveryAttempt]:
        attempts = []
        for entry in self._entries():
            if entry.get("ledger_event") != "delivery_attempt":
                continue
            if entry.get("incident_id") != incident_id:
                continue
            attempts.append(DeliveryAttempt(
                incident_id=incident_id,
                recipient=entry["recipient"],
                attempt=int(entry["attempt"]),
                attempted_at=_decode(entry["attempted_at"]),
                provider_message_id=entry.get("provider_message_id"),
                text_sha256=entry["text_sha256"],
                readback_sha256=entry.get("readback_sha256"),
                status=entry["status"],
                error_code=entry.get("error_code"),
            ))
        return attempts

    def delivery_attempts(self, incident_id: str) -> list[DeliveryAttempt]:
        """Return immutable delivery evidence for provider-event correlation."""
        return self._delivery_attempts(incident_id)

    def record_delivery(
        self,
        incident_id: str,
        *,
        recipient: str,
        provider_message_id: Optional[str],
        text: str,
        readback_text: Optional[str],
        attempted_at: datetime,
        error_code: Optional[str] = None,
    ) -> DeliveryAttempt:
        """Append one metadata-only per-recipient attempt with exact hash read-back."""
        if recipient not in MANDATORY_RECIPIENTS:
            raise ValueError("recipient is not in the MEDIC mandatory allowlist")
        for name, value in (("provider_message_id", provider_message_id), ("error_code", error_code)):
            if value is not None and (
                not _SAFE_LEDGER_VALUE.fullmatch(str(value))
                or _SENSITIVE_LEDGER_VALUE.search(str(value))
            ):
                raise ValueError(f"unsafe {name}")
        attempted_at = _utc(attempted_at)
        text_hash = hashlib.sha256(str(text).encode("utf-8")).hexdigest()
        readback_hash = (
            hashlib.sha256(str(readback_text).encode("utf-8")).hexdigest()
            if readback_text is not None else None
        )
        confirmed = bool(provider_message_id) and text_hash == readback_hash
        status = "confirmed" if confirmed else "failed"
        with self._locked():
            if incident_id not in self._states()[0]:
                raise KeyError(incident_id)
            attempt = 1 + sum(
                item.recipient == recipient
                for item in self._delivery_attempts(incident_id)
            )
            entry = {
                "ledger_event": "delivery_attempt",
                "incident_id": incident_id,
                "recipient": recipient,
                "attempt": attempt,
                "attempted_at": _encode(attempted_at),
                "provider_message_id": provider_message_id,
                "text_sha256": text_hash,
                "readback_sha256": readback_hash,
                "status": status,
                "error_code": error_code or (None if confirmed else "readback_unconfirmed"),
            }
            self._append(entry)
        return DeliveryAttempt(
            incident_id=incident_id,
            recipient=recipient,
            attempt=attempt,
            attempted_at=attempted_at,
            provider_message_id=provider_message_id,
            text_sha256=text_hash,
            readback_sha256=readback_hash,
            status=status,
            error_code=entry["error_code"],
        )

    def delivery_status(self, incident_id: str) -> str:
        attempts = self._delivery_attempts(incident_id)
        if not attempts:
            return "pending"
        confirmed = {item.recipient for item in attempts if item.status == "confirmed"}
        return "distributed" if confirmed == set(MANDATORY_RECIPIENTS) else "partial"

    def is_distributed(self, incident_id: str) -> bool:
        return self.delivery_status(incident_id) == "distributed"

    def acknowledgements(self, incident_id: str) -> dict[str, Acknowledgement]:
        """Return only explicit operator acknowledgements, never delivery readback."""
        if incident_id not in self._states()[0]:
            raise KeyError(incident_id)
        acknowledgements: dict[str, Acknowledgement] = {}
        for entry in self._entries():
            if (
                entry.get("ledger_event") == "acknowledgement"
                and entry.get("incident_id") == incident_id
            ):
                acknowledgements[entry["recipient"]] = Acknowledgement(
                    incident_id=incident_id,
                    recipient=entry["recipient"],
                    operator=entry["operator"],
                    source=entry["source"],
                    acknowledged_at=_decode_required(entry["acknowledged_at"]),
                )
        return acknowledgements

    def record_acknowledgement(
        self,
        incident_id: str,
        *,
        recipient: str,
        operator: str,
        source: str,
        acknowledged_at: datetime,
    ) -> Acknowledgement:
        """Persist an explicit operator action for one intended recipient."""
        if recipient not in MANDATORY_RECIPIENTS:
            raise ValueError("recipient is not in the MEDIC mandatory allowlist")
        operator = _require_safe("operator", operator)
        source = _require_safe("source", source)
        acknowledged_at = _utc(acknowledged_at)
        with self._locked():
            incident = self._states()[0].get(incident_id)
            if incident is None:
                raise KeyError(incident_id)
            existing = self.acknowledgements(incident_id)
            if recipient in existing:
                return existing[recipient]
            self._append({
                "ledger_event": "acknowledgement",
                "incident_id": incident_id,
                "recipient": recipient,
                "operator": operator,
                "source": source,
                "acknowledged_at": _encode(acknowledged_at),
            })
            if (
                incident.state in {"reported", "re_escalated"}
                and set(existing) | {recipient} == set(MANDATORY_RECIPIENTS)
            ):
                self._append({
                    "ledger_event": "transition",
                    "incident_id": incident_id,
                    "state": "acknowledged",
                    "occurred_at": _encode(acknowledged_at),
                })
        return Acknowledgement(
            incident_id, recipient, operator, source, acknowledged_at
        )

    def re_escalate_if_unacknowledged(
        self,
        incident_id: str,
        *,
        now: datetime,
        acknowledgement_timeout: timedelta,
    ) -> Optional[Incident]:
        """Apply escalation cadence only while explicit acknowledgements are missing."""
        now = _utc(now)
        with self._locked():
            incident = self._states()[0].get(incident_id)
            if incident is None:
                raise KeyError(incident_id)
            if incident.state not in {"reported", "re_escalated"}:
                return None
            if set(self.acknowledgements(incident_id)) == set(MANDATORY_RECIPIENTS):
                return None
            anchor = incident.re_escalated_at or incident.reported_at
            if anchor is None or now < anchor + acknowledgement_timeout:
                return None
            self._append({
                "ledger_event": "transition",
                "incident_id": incident_id,
                "state": "re_escalated",
                "occurred_at": _encode(now),
            })
            return self._states()[0][incident_id]

    def re_escalate_acknowledged_once(
        self,
        incident_id: str,
        *,
        now: datetime,
        operator_present: bool,
        timeout: timedelta = timedelta(hours=2),
    ) -> Optional[Incident]:
        """Re-escalate an acknowledged incident once at timeout or next presence."""
        now = _utc(now)
        with self._locked():
            incident = self._states()[0].get(incident_id)
            if incident is None:
                raise KeyError(incident_id)
            if incident.state != "acknowledged" or incident.acknowledged_at is None:
                return None
            if not operator_present and now < incident.acknowledged_at + timeout:
                return None
            self._append({
                "ledger_event": "transition",
                "incident_id": incident_id,
                "state": "re_escalated",
                "occurred_at": _encode(now),
            })
            return self._states()[0][incident_id]

    def recovery_evidence(self, incident_id: str) -> list[RecoveryEvidence]:
        if incident_id not in self._states()[0]:
            raise KeyError(incident_id)
        return [
            RecoveryEvidence(
                incident_id=incident_id,
                evidence_kind=entry["evidence_kind"],
                evidence_id=entry["evidence_id"],
                observed_at=_decode_required(entry["observed_at"]),
            )
            for entry in self._entries()
            if entry.get("ledger_event") == "recovery_evidence"
            and entry.get("incident_id") == incident_id
        ]

    def resolve_with_recovery(
        self,
        incident_id: str,
        *,
        evidence_kind: str,
        evidence_id: str,
        observed_at: datetime,
    ) -> Incident:
        """Resolve only from direct evidence appropriate to the original trigger."""
        evidence_kind = _require_safe("evidence_kind", evidence_kind)
        evidence_id = _require_safe("evidence_id", evidence_id)
        observed_at = _utc(observed_at)
        with self._locked():
            incident = self._states()[0].get(incident_id)
            if incident is None:
                raise KeyError(incident_id)
            if evidence_kind not in _RECOVERY_EVIDENCE_BY_TRIGGER.get(
                incident.trigger_kind, set()
            ):
                raise ValueError("recovery evidence kind does not match incident trigger")
            self._append({
                "ledger_event": "recovery_evidence",
                "incident_id": incident_id,
                "evidence_kind": evidence_kind,
                "evidence_id": evidence_id,
                "observed_at": _encode(observed_at),
            })
            self._append({
                "ledger_event": "transition",
                "incident_id": incident_id,
                "state": "resolved",
                "occurred_at": _encode(observed_at),
            })
            return self._states()[0][incident_id]

    def get(self, incident_id: str) -> Incident:
        with self._locked():
            incidents, _ = self._states()
            try:
                return incidents[incident_id]
            except KeyError:
                raise KeyError(incident_id) from None

    def active(self) -> list[Incident]:
        with self._locked():
            incidents, _ = self._states()
            return [item for item in incidents.values() if item.state != "resolved"]

    def all(self) -> list[Incident]:
        """Every incident this ledger has ever recorded, regardless of state -- for historical
        analysis (``agent.medic_audit_report``), where a RESOLVED incident's own history matters
        just as much as a still-open one. ``active()`` deliberately excludes resolved incidents
        for its own real purpose (only currently-open work needs the ladder/interactivity's live
        attention); this is the distinct, equally real "everything, ever" read path."""
        with self._locked():
            incidents, _ = self._states()
            return list(incidents.values())

    def resolve_absent(
        self, session_id: str, active_trigger_kinds: set[str], *, observed_at: datetime
    ) -> list[Incident]:
        """Compatibility reconciliation: absence is not recovery evidence."""
        _utc(observed_at)
        return []


def default_incident_ledger() -> IncidentLedger:
    return IncidentLedger(get_hermes_home() / "medic" / "incident-ledger.jsonl")
