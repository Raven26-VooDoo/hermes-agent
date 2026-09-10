"""MEDIC signal recording (agent.medic_signals) and its real call site
(run_agent.AIAgent._set_tool_guardrail_halt), ECO-2026-000074 rebuild 2026-09-09.

Two things must hold: the recorder itself round-trips correctly and never
raises, and the real guardrail-halt choke point actually calls it exactly
once per turn -- matching the existing ``_tool_guardrail_halt_decision is
None`` guard, not a second, independent condition that could drift from it.
"""
from __future__ import annotations

import json
from types import SimpleNamespace

from agent.medic_signals import (
    _events_path, read_events_since, record_tool_guardrail_halt, record_turn_liveness_abort,
)
from agent.tool_guardrails import ToolCallGuardrailController, ToolGuardrailDecision
from run_agent import AIAgent


def _fake_agent(session_id="s1"):
    return SimpleNamespace(
        session_id=session_id,
        _tool_guardrails=ToolCallGuardrailController(),
        _tool_guardrail_halt_decision=None,
    )


def test_record_tool_guardrail_halt_round_trips(tmp_path, monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    record_tool_guardrail_halt("sess-1", action="block", code="identical_call", tool_name="web_search", count=5)

    events = read_events_since(0.0)
    assert len(events) == 1
    assert events[0]["kind"] == "tool_guardrail_halt"
    assert events[0]["session_id"] == "sess-1"
    assert events[0]["action"] == "block"
    assert events[0]["code"] == "identical_call"
    assert events[0]["tool_name"] == "web_search"
    assert events[0]["count"] == 5


def test_read_events_since_filters_by_timestamp_and_kind(tmp_path, monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    path = _events_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps({"ts": 100.0, "kind": "tool_guardrail_halt", "session_id": "old"}) + "\n")
        fh.write(json.dumps({"ts": 200.0, "kind": "tool_guardrail_halt", "session_id": "new"}) + "\n")
        fh.write(json.dumps({"ts": 200.0, "kind": "some_other_kind", "session_id": "new"}) + "\n")

    since = read_events_since(150.0)
    assert [e["session_id"] for e in since] == ["new", "new"]

    filtered = read_events_since(0.0, kinds={"tool_guardrail_halt"})
    assert [e["session_id"] for e in filtered] == ["old", "new"]


def test_read_events_since_tolerates_corrupt_line_and_missing_file(tmp_path, monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    assert read_events_since(0.0) == []  # file doesn't exist yet

    path = _events_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("not json at all\n")
        fh.write(json.dumps({"ts": 1.0, "kind": "tool_guardrail_halt", "session_id": "a"}) + "\n")
    assert [e["session_id"] for e in read_events_since(0.0)] == ["a"]


def test_recording_failure_never_raises(monkeypatch):
    """A broken filesystem must never surface as an exception to the caller --
    same discipline as every other MEDIC recorder in this design."""
    def _boom(*a, **k):
        raise OSError("disk full")
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", _boom)
    record_tool_guardrail_halt("s1", action="block", code="x", tool_name="y", count=1)  # must not raise


def test_read_events_since_survives_path_resolution_failure(monkeypatch):
    """Found by independent review: read_events_since called _events_path()
    (which resolves get_hermes_home()) OUTSIDE its own try block -- the same
    class of bug already fixed once on the write side. Its own docstring
    promises "best-effort," which must hold for path resolution too, not
    just for a corrupt line inside an already-open file."""
    def _boom(*a, **k):
        raise OSError("disk full")
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", _boom)
    assert read_events_since(0.0) == []  # must not raise


def test_real_guardrail_halt_choke_point_records_exactly_once(tmp_path, monkeypatch):
    """The real _set_tool_guardrail_halt is the actual call site -- not a
    reimplementation of its guard condition. A second should_halt decision
    in the same turn must not double-record, matching the existing
    _tool_guardrail_halt_decision is None gate exactly."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    agent = _fake_agent(session_id="sess-real")
    decision1 = ToolGuardrailDecision(action="block", code="identical_call", tool_name="web_search", count=5)
    decision2 = ToolGuardrailDecision(action="halt", code="identical_call", tool_name="web_search", count=6)

    AIAgent._set_tool_guardrail_halt(agent, decision1)
    AIAgent._set_tool_guardrail_halt(agent, decision2)  # already halted this turn -- must not re-record

    events = read_events_since(0.0)
    assert len(events) == 1
    assert events[0]["session_id"] == "sess-real"
    assert events[0]["count"] == 5  # from decision1, proving decision2 was never recorded


def test_real_guardrail_halt_choke_point_ignores_non_halting_decisions(tmp_path, monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    agent = _fake_agent()
    AIAgent._set_tool_guardrail_halt(agent, ToolGuardrailDecision(action="warn", code="x", tool_name="y", count=1))
    assert read_events_since(0.0) == []


def test_medic_recording_failure_does_not_break_the_real_halt_decision(tmp_path, monkeypatch):
    """Even if MEDIC's own recording explodes, the real guardrail halt state
    the agent loop depends on must still be set correctly."""
    def _boom(*a, **k):
        raise RuntimeError("medic recorder is broken")
    monkeypatch.setattr("agent.medic_signals.record_tool_guardrail_halt", _boom)
    agent = _fake_agent()
    decision = ToolGuardrailDecision(action="block", code="x", tool_name="y", count=1)
    AIAgent._set_tool_guardrail_halt(agent, decision)  # must not raise
    assert agent._tool_guardrail_halt_decision is decision


def test_record_turn_liveness_abort_round_trips(tmp_path, monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    record_turn_liveness_abort("sess-1", idle_seconds=650.5)
    events = read_events_since(0.0)
    assert len(events) == 1
    assert events[0]["kind"] == "turn_liveness_abort"
    assert events[0]["session_id"] == "sess-1"
    assert events[0]["idle_seconds"] == 650.5


def test_turn_liveness_abort_recording_failure_never_raises(monkeypatch):
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: (_ for _ in ()).throw(OSError("disk full")))
    record_turn_liveness_abort("s1", idle_seconds=1.0)  # must not raise


def test_real_watchdog_committed_abort_records_exactly_at_definitive_settlement(tmp_path, monkeypatch):
    """The real hook, at the real call site -- not a reimplementation of its
    trigger condition. Must fire from _surface_committed_abort (the
    DEFINITIVE settlement, after commit_abort succeeded and the turn is
    deactivated), never from _surface_stall (the earlier, still-vetoable
    pre-commit observation)."""
    monkeypatch.setattr("agent.medic_signals.get_hermes_home", lambda: tmp_path)
    from agent.turn_liveness import ActivitySnapshot, TurnLivenessWatchdog

    agent = SimpleNamespace(session_id="sess-watchdog", _last_activity_desc="stuck on tool_executor")
    watchdog = TurnLivenessWatchdog(
        agent, session_id="sess-watchdog", timeout_s=600.0, poll_s=15.0,
        stop_event=None, activity_lock=None,
        is_turn_active=lambda: True, commit_abort=lambda *a: True, deactivate_turn=lambda: None,
    )
    snapshot = ActivitySnapshot(generation=1, activity_ts=1000.0, idle_seconds=650.0)

    # Pre-commit surface must NOT record anything -- it can still be vetoed.
    watchdog._surface_stall(snapshot)
    assert read_events_since(0.0) == []

    # Definitive settlement -- must record exactly once.
    watchdog._surface_committed_abort(snapshot)
    events = read_events_since(0.0)
    assert len(events) == 1
    assert events[0]["session_id"] == "sess-watchdog"
    assert events[0]["idle_seconds"] == 650.0


def test_watchdog_recording_failure_does_not_break_the_real_committed_abort(monkeypatch, caplog):
    """Even if MEDIC's own recording explodes, the real, already-committed
    abort/lease-release outcome (and the operator-facing warning) must
    still go out."""
    def _boom(*a, **k):
        raise RuntimeError("medic recorder is broken")
    monkeypatch.setattr("agent.medic_signals.record_turn_liveness_abort", _boom)
    from agent.turn_liveness import ActivitySnapshot, TurnLivenessWatchdog

    warnings_emitted = []
    agent = SimpleNamespace(
        session_id="sess-1", _last_activity_desc="x",
        _emit_warning=lambda text: warnings_emitted.append(text),
    )
    watchdog = TurnLivenessWatchdog(
        agent, session_id="sess-1", timeout_s=600.0, poll_s=15.0,
        stop_event=None, activity_lock=None,
        is_turn_active=lambda: True, commit_abort=lambda *a: True, deactivate_turn=lambda: None,
    )
    snapshot = ActivitySnapshot(generation=1, activity_ts=1000.0, idle_seconds=650.0)
    watchdog._surface_committed_abort(snapshot)  # must not raise
    assert any("aborted by the liveness watchdog" in w for w in warnings_emitted)
