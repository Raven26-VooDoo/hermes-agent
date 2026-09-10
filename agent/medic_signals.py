"""MEDIC signal recording (ECO-2026-000074 rebuild, 2026-09-09).

Durable, append-only, best-effort. The single public writer here only
*records that a real event already happened* elsewhere — it never decides
anything, and a recording failure (disk full, permissions, corrupt file)
must never affect the real guardrail decision it observes. Callers wrap
nothing; this module wraps itself.

Two producers, writing to ``events.jsonl``:
  - ``record_tool_guardrail_halt``, called from the single real choke point
    where every ``should_halt`` decision already lands
    (``run_agent.py:_set_tool_guardrail_halt``), not from any of the sites
    in ``agent/tool_guardrails.py`` that construct a decision. Guardrail
    decision logic itself is untouched.
  - ``record_turn_liveness_abort``, called from
    ``agent/turn_liveness.py:TurnLivenessWatchdog._surface_committed_abort``
    -- the DEFINITIVE settlement point (abort committed, lease deactivated),
    never the earlier ``_surface_stall`` pre-commit observation, which can
    still be vetoed if the turn resumes before the abort actually commits.
    This mechanism already exists and already recovers on its own (force-
    interrupts the turn, releases the lease); the recorder adds nothing to
    that recovery -- it only makes sure a real stall-and-recovery event
    becomes a durable, reportable signal instead of only a log line and a
    UI warning in whatever session window happened to be open at the time.

Scope note (rebuild decision, not an oversight): the prior candidate also had
an ``ECOGovernanceBlocked`` producer. That module fell out of `main` during
the original MEDIC effort's own churn and is out of scope for this rebuild —
see the plan doc's "real decision" section. This file only ever had the two
producers; dropping one is not a partial rewrite of a bigger thing.
"""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Iterable

from hermes_constants import get_hermes_home

_write_lock = threading.Lock()


def _medic_dir() -> Path:
    return get_hermes_home() / "medic"


def _events_path() -> Path:
    return _medic_dir() / "events.jsonl"


def _append_jsonl(path: Path, entry: dict) -> None:
    try:
        with _write_lock:
            path.parent.mkdir(parents=True, exist_ok=True)
            line = json.dumps(entry, ensure_ascii=False, sort_keys=True, default=str) + "\n"
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(line)
    except Exception:
        pass  # Recording must never affect the real decision it observes.


def record_tool_guardrail_halt(
    session_id: str, *, action: str, code: str, tool_name: str, count: int
) -> None:
    """Record a should_halt guardrail decision at its single consumption choke point.

    The whole body is wrapped, not just the file write inside ``_append_jsonl``: resolving
    ``_events_path()`` itself calls ``get_hermes_home()``, which is evaluated as a call argument
    before ``_append_jsonl``'s own try/except ever runs -- a failure there (or in any future path
    logic added to this function) must not escape either, per this module's own "never affect the
    real decision it observes" invariant.
    """
    try:
        _append_jsonl(_events_path(), {
            "ts": time.time(),
            "kind": "tool_guardrail_halt",
            "session_id": session_id or "",
            "action": action,
            "code": code,
            "tool_name": tool_name,
            "count": count,
        })
    except Exception:
        pass


def record_turn_liveness_abort(session_id: str, *, idle_seconds: float) -> None:
    """Record a committed turn-liveness abort at its single definitive settlement point.

    Same "whole body wrapped, never affect the real decision" discipline as
    ``record_tool_guardrail_halt`` -- by the time this is called the real abort has already
    committed and the lease already deactivated; this recorder can never fail in a way that
    changes that outcome, only in a way that loses the record of it having happened.
    """
    try:
        _append_jsonl(_events_path(), {
            "ts": time.time(),
            "kind": "turn_liveness_abort",
            "session_id": session_id or "",
            "idle_seconds": idle_seconds,
        })
    except Exception:
        pass


def read_events_since(since_ts: float, *, kinds: Iterable[str] | None = None) -> list[dict]:
    """Best-effort tail read. Tolerant of a concurrently-appended or corrupt line.

    The whole body is wrapped in one try/except -- ``_events_path()`` and ``path.exists()``
    themselves can raise (path resolution failing the same way ``record_tool_guardrail_halt``'s
    own path resolution once did), and a "best-effort" reader that isn't actually exception-safe
    on every line before its own try block starts is the same bug this module already fixed once
    on the write side (found by independent review).
    """
    out: list[dict] = []
    try:
        path = _events_path()
        if not path.exists():
            return out
        wanted = set(kinds) if kinds is not None else None
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except Exception:
                    continue
                if not isinstance(entry, dict):
                    continue
                if entry.get("ts", 0) < since_ts:
                    continue
                if wanted is not None and entry.get("kind") not in wanted:
                    continue
                out.append(entry)
    except Exception:
        return out
    return out
