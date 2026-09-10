"""agent.medic_pulse -- pure decision logic, ECO-2026-000074 rebuild 2026-09-09.

Unit-level equivalents of the design's Tests A-D (the real, live versions of A-D run against the
actual gateway in Milestone 7 -- these pin the pure decision function itself so the live hook
can never silently drift from it).
"""
from __future__ import annotations

from agent.medic_pulse import (
    DEFAULT_MISSED_CYCLES_THRESHOLD,
    REESCALATE_AFTER_ACK_SECONDS,
    RENOTIFY_SECONDS,
    IncidentState,
    PulseSnapshot,
    is_911,
    should_notify,
)


def _healthy(**overrides):
    base = dict(
        heartbeat_ok=True, missed_heartbeat_cycles=0, child_stale=False,
        tool_guardrail_block=False, process_alive=True,
    )
    base.update(overrides)
    return PulseSnapshot(**base)


# ── Test A equivalent: long healthy run must never trigger, no matter how long ──

def test_a_healthy_heartbeat_never_triggers_regardless_of_cycle_count():
    assert is_911(_healthy(missed_heartbeat_cycles=0)) is False
    # heartbeat_ok short-circuits before missed_heartbeat_cycles is even consulted --
    # a huge cycle count on an otherwise-healthy pulse must still not trigger.
    assert is_911(_healthy(heartbeat_ok=True, missed_heartbeat_cycles=999999)) is False


# ── Test B equivalent: killed/frozen heartbeat must trigger ──

def test_b_lost_heartbeat_triggers_at_threshold():
    below = _healthy(heartbeat_ok=False, missed_heartbeat_cycles=DEFAULT_MISSED_CYCLES_THRESHOLD - 1)
    at = _healthy(heartbeat_ok=False, missed_heartbeat_cycles=DEFAULT_MISSED_CYCLES_THRESHOLD)
    assert is_911(below) is False
    assert is_911(at) is True


def test_missed_threshold_override_is_actually_honored_not_just_the_default():
    """Found by independent review: no test exercised a non-default
    missed_threshold, leaving the parameter's own wiring unverified even
    though the default-threshold behavior was well covered."""
    snap = _healthy(heartbeat_ok=False, missed_heartbeat_cycles=1)
    assert is_911(snap, missed_threshold=2) is False
    assert is_911(snap, missed_threshold=1) is True


# ── Test C equivalent: guardrail block triggers instantly, not on a timer ──

def test_c_guardrail_block_triggers_immediately_even_with_healthy_heartbeat():
    snap = _healthy(heartbeat_ok=True, missed_heartbeat_cycles=0, tool_guardrail_block=True)
    assert is_911(snap) is True


def test_child_stale_triggers_regardless_of_heartbeat():
    snap = _healthy(heartbeat_ok=True, child_stale=True)
    assert is_911(snap) is True


def test_process_not_alive_always_triggers_first():
    snap = _healthy(process_alive=False, heartbeat_ok=True, tool_guardrail_block=False, child_stale=False)
    assert is_911(snap) is True


def test_all_clear_never_triggers():
    assert is_911(_healthy()) is False


def test_mission_silence_triggers_immediately_regardless_of_heartbeat():
    """The actual primary Job 1 signal (VooDoo direct correction, 2026-09-09):
    a delegated kanban task going silent for hours must trip is_911
    unconditionally, same as tool_guardrail_block -- never gated behind a
    cycle count of its own."""
    snap = _healthy(heartbeat_ok=True, missed_heartbeat_cycles=0, mission_silent=True)
    assert is_911(snap) is True


def test_mission_silence_defaults_to_false_and_does_not_affect_existing_callers():
    assert is_911(_healthy()) is False  # _healthy() never sets mission_silent explicitly


# ── should_notify: dedup/re-notify/re-escalate cadence ──

def test_should_notify_false_when_not_a_trigger():
    assert should_notify(False, IncidentState(status="none")) is False


def test_should_notify_true_for_a_brand_new_or_resolved_incident():
    assert should_notify(True, IncidentState(status="none")) is True
    assert should_notify(True, IncidentState(status="")) is True
    assert should_notify(True, IncidentState(status="resolved")) is True


def test_should_notify_respects_renotify_cooldown_while_reported():
    just_notified = IncidentState(status="reported", seconds_since_last_notify=RENOTIFY_SECONDS - 1)
    cooldown_elapsed = IncidentState(status="reported", seconds_since_last_notify=RENOTIFY_SECONDS)
    never_recorded = IncidentState(status="reported", seconds_since_last_notify=None)
    assert should_notify(True, just_notified) is False
    assert should_notify(True, cooldown_elapsed) is True
    assert should_notify(True, never_recorded) is True  # missing timestamp fails open, not closed


def test_should_notify_acknowledged_incident_reescalates_after_two_hours_or_on_voodoo_presence():
    still_within_window = IncidentState(status="acknowledged", seconds_since_ack=REESCALATE_AFTER_ACK_SECONDS - 1)
    past_window = IncidentState(status="acknowledged", seconds_since_ack=REESCALATE_AFTER_ACK_SECONDS)
    voodoo_just_showed_up = IncidentState(status="acknowledged", seconds_since_ack=1, voodoo_present=True)
    assert should_notify(True, still_within_window) is False
    assert should_notify(True, past_window) is True
    assert should_notify(True, voodoo_just_showed_up) is True


def test_should_notify_acknowledged_with_no_ack_timestamp_does_not_reescalate():
    """Fails closed here (opposite of the reported-state case) -- an
    acknowledged incident with no recorded ack time has no way to prove the
    2-hour window has actually elapsed, so it must not re-page."""
    assert should_notify(True, IncidentState(status="acknowledged", seconds_since_ack=None)) is False
