"""Durable per-trigger MEDIC incident lifecycle (ECO-2026-000074 rebuild, 2026-09-09).

Adapted from the prior candidate's test suite -- lifecycle logic is unchanged (dataclasses,
IncidentLedger, incident_retry_due all reused as-is per the plan's reuse decision), so these
pin the same real behavior. Tests exercising the now-deleted lease_expiry/lease_discrepancy
trigger types and the eco_governance_blocked signal are dropped entirely, not adapted --
that ground belongs to the supervision layer (kanban worker/observer PID-death detection,
already live on main) and is explicitly out of scope for this rebuild. Two tests that used
"lease_expiry" merely as an example of "some other distinct trigger kind" (not testing lease
logic itself) are kept with "heartbeat_loss" substituted, preserving their real intent.
"""

from datetime import datetime, timedelta, timezone
import hashlib

from types import SimpleNamespace
import pytest

from agent.medic_incidents import (
    MANDATORY_RECIPIENTS,
    IncidentLedger,
    TriggerObservation,
    incident_retry_due,
    observations_from_snapshot,
)


NOW = datetime(2026, 8, 26, 20, 0, tzinfo=timezone.utc)


def _trigger(kind="tool_guardrail", evidence_id="event-1", **changes):
    values = {
        "kind": kind,
        "provenance": "agent.tool_guardrails:decision-consumption",
        "evidence_id": evidence_id,
        "treatment_authority": "ECO-2026-000074:test-only",
        "requires_confirmation": False,
    }
    values.update(changes)
    return TriggerObservation(**values)


def test_distinct_trigger_classes_create_immutable_incidents(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")

    first = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    duplicate = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    second = ledger.observe(
        "sess-1",
        _trigger(
            kind="heartbeat_loss",
            provenance="hermes_state.sessions.last_active",
            evidence_id="heartbeat-9",
        ),
        observed_at=NOW,
    )

    assert first is not None
    assert duplicate == first
    assert second is not None and second.incident_id != first.incident_id
    assert {item.trigger_kind for item in ledger.active()} == {
        "tool_guardrail",
        "heartbeat_loss",
    }


def test_malformed_ledger_fails_closed_without_rewriting_evidence(tmp_path):
    path = tmp_path / "incidents.jsonl"
    ledger = IncidentLedger(path)
    ledger.observe("sess-1", _trigger(), observed_at=NOW)
    with path.open("a", encoding="utf-8") as handle:
        handle.write("{corrupt-json\n")
    before = hashlib.sha256(path.read_bytes()).hexdigest()

    with pytest.raises(RuntimeError, match=r"incident ledger corrupt.*line 3"):
        ledger.active()

    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_non_utf8_ledger_fails_closed_with_line_provenance(tmp_path):
    path = tmp_path / "incidents.jsonl"
    path.write_bytes(b'{"ledger_event":"observation"}\n\xff\xfe\n')

    with pytest.raises(RuntimeError, match=r"incident ledger corrupt.*line 2"):
        IncidentLedger(path).active()


def test_stale_child_requires_two_matching_observations_and_binds_authority(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    stale = _trigger(
        kind="stale_child",
        provenance="kanban.child.updated_at+dispatch_stale_timeout",
        evidence_id="child:t_1:run:7",
        treatment_authority="authority:test-owned-child:t_1",
        requires_confirmation=True,
    )

    assert ledger.observe("parent", stale, observed_at=NOW) is None
    incident = ledger.observe("parent", stale, observed_at=NOW)

    assert incident is not None
    assert incident.treatment_authority == "authority:test-owned-child:t_1"
    assert incident.confirmation_count == 2


def test_attempts_survive_restart_with_backoff_and_stable_idempotency(tmp_path):
    path = tmp_path / "incidents.jsonl"
    ledger = IncidentLedger(path)
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    assert incident is not None

    first = ledger.record_attempt(
        incident.incident_id, success=False, attempted_at=NOW, error_code="offline"
    )
    restarted = IncidentLedger(path)
    state = restarted.get(incident.incident_id)

    assert first.attempt == 1
    assert first.idempotency_key == f"medic:{incident.incident_id}:notify"
    assert state.attempts == 1
    assert state.next_attempt_at > NOW
    second = restarted.record_attempt(
        incident.incident_id,
        success=False,
        attempted_at=state.next_attempt_at,
        error_code="offline",
    )
    assert second.attempt == 2
    assert second.idempotency_key == first.idempotency_key
    retry_state = restarted.get(incident.incident_id)
    assert retry_state.next_attempt_at > state.next_attempt_at
    assert incident_retry_due(retry_state, retry_state.next_attempt_at)
    assert not incident_retry_due(retry_state, NOW)


def test_explicit_acknowledgements_are_durable_per_recipient_and_not_inferred_from_delivery(tmp_path):
    path = tmp_path / "incidents.jsonl"
    ledger = IncidentLedger(path)
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    ledger.transition(incident.incident_id, "reported", occurred_at=NOW)
    ledger.record_delivery(
        incident.incident_id,
        recipient="team",
        provider_message_id="file-1",
        text="report",
        readback_text="report",
        attempted_at=NOW,
    )

    assert IncidentLedger(path).acknowledgements(incident.incident_id) == {}
    assert IncidentLedger(path).get(incident.incident_id).state == "reported"

    for recipient, operator in (
        ("team", "operator-team"),
        ("ULTRON", "operator-ultron"),
        ("VooDoo Slack", "operator-voodoo"),
    ):
        IncidentLedger(path).record_acknowledgement(
            incident.incident_id,
            recipient=recipient,
            operator=operator,
            source="slack-action",
            acknowledged_at=NOW,
        )

    restarted = IncidentLedger(path)
    assert set(restarted.acknowledgements(incident.incident_id)) == set(MANDATORY_RECIPIENTS)
    assert restarted.get(incident.incident_id).state == "acknowledged"


def test_unacknowledged_incident_re_escalates_only_when_policy_due(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    ledger.transition(incident.incident_id, "reported", occurred_at=NOW)

    assert ledger.re_escalate_if_unacknowledged(
        incident.incident_id,
        now=NOW + timedelta(minutes=4),
        acknowledgement_timeout=timedelta(minutes=5),
    ) is None
    escalated = ledger.re_escalate_if_unacknowledged(
        incident.incident_id,
        now=NOW + timedelta(minutes=5),
        acknowledgement_timeout=timedelta(minutes=5),
    )

    assert escalated is not None and escalated.state == "re_escalated"
    assert IncidentLedger(ledger.path).get(incident.incident_id).re_escalated_at == NOW + timedelta(minutes=5)


def test_absence_never_resolves_without_trigger_appropriate_recovery_proof(tmp_path):
    path = tmp_path / "incidents.jsonl"
    ledger = IncidentLedger(path)
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    ledger.transition(incident.incident_id, "reported", occurred_at=NOW)

    assert ledger.resolve_absent("sess-1", set(), observed_at=NOW) == []
    assert ledger.get(incident.incident_id).state == "reported"
    with pytest.raises(ValueError, match="recovery evidence kind"):
        ledger.resolve_with_recovery(
            incident.incident_id,
            evidence_kind="fresh_healthy_pulse",
            evidence_id="pulse-1",
            observed_at=NOW,
        )

    resolved = ledger.resolve_with_recovery(
        incident.incident_id,
        evidence_kind="operator_disposition",
        evidence_id="disposition-1",
        observed_at=NOW,
    )
    restarted = IncidentLedger(path)
    assert resolved.state == "resolved"
    assert restarted.recovery_evidence(incident.incident_id)[0].evidence_id == "disposition-1"
    assert restarted.get(incident.incident_id).resolved_at == NOW


def test_resolved_trigger_can_open_new_incident_without_reusing_identity(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    first = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    ledger.transition(first.incident_id, "resolved", occurred_at=NOW)

    reopened = ledger.observe("sess-1", _trigger(), observed_at=NOW)

    assert reopened.incident_id != first.incident_id


def test_snapshot_triggers_have_authoritative_provenance_and_separate_keys():
    """Adapted: the reference version also set lease_stale=True and
    eco_governance_blocked=True and asserted matching trigger kinds -- both
    dropped from this rebuild's PulseSnapshot entirely (see agent.medic_pulse
    module docstring), so those two trigger kinds can never appear here now.
    tool_guardrail and stale_child are unaffected and still assert exactly
    as before."""
    snapshot = SimpleNamespace(
        process_alive=True,
        heartbeat_ok=True,
        missed_heartbeat_cycles=0,
        child_stale=True,
        tool_guardrail_block=True,
    )
    # Real shape from agent.medic_signals.record_tool_guardrail_halt -- not
    # "event_id"/"site", which that recorder has never written (found by
    # independent review; see the fix note on the guardrail branch below).
    events = [
        {"kind": "tool_guardrail_halt", "action": "block", "code": "identical_call", "tool_name": "web_search"},
    ]

    triggers = observations_from_snapshot("sess-1", snapshot, events)

    assert {item.kind for item in triggers} == {"stale_child", "tool_guardrail"}
    by_kind = {item.kind: item for item in triggers}
    assert by_kind["tool_guardrail"].evidence_id == "sess-1:guardrail:web_search:identical_call"
    assert by_kind["tool_guardrail"].provenance == "agent.tool_guardrails:web_search"
    assert by_kind["stale_child"].requires_confirmation is True
    assert by_kind["stale_child"].treatment_authority == "report-only:no-process-action"


def test_multiple_distinct_guardrail_events_in_one_batch_each_produce_their_own_observation():
    """Found by a second independent review round, once a real caller
    (gateway.medic_watcher.run_watcher_tick) started passing a BATCH of
    events per call instead of at most one: the original version picked a
    SINGLE guardrail event via a kind-keyed dict comprehension, so two
    DIFFERENT halts (different tool, different code) landing in the same
    batch silently collapsed into one observation -- and since the real
    caller advances its own read cursor past the whole batch regardless,
    the dropped one was gone for good, not merely deferred to next time."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=True,
    )
    events = [
        {"kind": "tool_guardrail_halt", "action": "block", "code": "identical_call", "tool_name": "web_search"},
        {"kind": "tool_guardrail_halt", "action": "halt", "code": "rate_limited", "tool_name": "shell_exec"},
    ]
    triggers = observations_from_snapshot("sess-1", snapshot, events)
    guardrail_triggers = [item for item in triggers if item.kind == "tool_guardrail"]
    assert len(guardrail_triggers) == 2
    assert {item.evidence_id for item in guardrail_triggers} == {
        "sess-1:guardrail:web_search:identical_call", "sess-1:guardrail:shell_exec:rate_limited",
    }


def test_duplicate_identical_guardrail_events_in_one_batch_produce_only_one_observation():
    """The same (tool_name, code) pair appearing twice in one batch (e.g.
    two identical halts landing before the next tick) must not produce two
    identical observations from a single call."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=True,
    )
    events = [
        {"kind": "tool_guardrail_halt", "action": "block", "code": "identical_call", "tool_name": "web_search"},
        {"kind": "tool_guardrail_halt", "action": "block", "code": "identical_call", "tool_name": "web_search"},
    ]
    triggers = observations_from_snapshot("sess-1", snapshot, events)
    assert len([item for item in triggers if item.kind == "tool_guardrail"]) == 1


def test_one_unsafe_guardrail_event_does_not_poison_the_rest_of_the_batch_or_other_branches():
    """Found by a second independent review round: the per-batch loop from
    the first fix still had no PER-EVENT isolation -- a single unsafe
    tool_name/code (rejected by TriggerObservation's own validation) raised
    out of the WHOLE function, aborting every sibling guardrail observation
    in the batch AND the heartbeat_loss/mission_silence branches below for
    the same identity, even though those have nothing to do with the bad
    event. A real caller's batch-level cursor advance made the good,
    discarded observations unrecoverable."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=False, missed_heartbeat_cycles=3,
        child_stale=False, tool_guardrail_block=True, mission_silent=True,
    )
    events = [
        {"kind": "tool_guardrail_halt", "action": "block", "code": "x", "tool_name": "mcp:claude@drive"},  # unsafe
        {"kind": "tool_guardrail_halt", "action": "block", "code": "identical_call", "tool_name": "web_search"},
    ]
    triggers = observations_from_snapshot("sess-1", snapshot, events)
    kinds = {item.kind for item in triggers}
    assert "heartbeat_loss" in kinds  # unaffected by the unsafe guardrail event
    assert "mission_silence" in kinds  # unaffected by the unsafe guardrail event
    guardrail_triggers = [item for item in triggers if item.kind == "tool_guardrail"]
    assert len(guardrail_triggers) == 1  # the good event still produced its own observation
    assert guardrail_triggers[0].evidence_id == "sess-1:guardrail:web_search:identical_call"


def test_a_malformed_ts_in_one_guardrail_event_does_not_poison_the_rest_of_the_batch():
    """Found by a THIRD independent review round: the per-event guard from
    the second round only caught ValueError, but source_time()'s
    datetime.fromtimestamp() raises OverflowError/OSError for an
    out-of-range epoch value -- a real, reachable case since
    medic/events.jsonl is explicitly documented as tolerant of corrupt
    lines. Must be caught the same as any other unsafe event, not just the
    ValueError case."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=False, missed_heartbeat_cycles=3,
        child_stale=False, tool_guardrail_block=True, mission_silent=True,
    )
    events = [
        {
            "kind": "tool_guardrail_halt", "action": "block", "code": "x", "tool_name": "web_search",
            "ts": 1e300, "clock": "unix-epoch-seconds-utc",  # out of range -- OverflowError, not ValueError
        },
        {"kind": "tool_guardrail_halt", "action": "block", "code": "identical_call", "tool_name": "shell_exec"},
    ]
    triggers = observations_from_snapshot("sess-1", snapshot, events)  # must not raise
    kinds = {item.kind for item in triggers}
    assert "heartbeat_loss" in kinds
    assert "mission_silence" in kinds
    guardrail_triggers = [item for item in triggers if item.kind == "tool_guardrail"]
    assert len(guardrail_triggers) == 1
    assert guardrail_triggers[0].evidence_id == "sess-1:guardrail:shell_exec:identical_call"


def test_all_guardrail_events_unsafe_still_produces_the_generic_fallback_not_nothing():
    """If every event in the batch is unsafe, tool_guardrail_block=True still
    means a real trigger happened -- must degrade to the generic fallback
    observation, not silently produce zero guardrail observations for an
    is_911-triggering signal."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=True,
    )
    events = [{"kind": "tool_guardrail_halt", "action": "block", "code": "x", "tool_name": "mcp:claude@drive"}]
    triggers = observations_from_snapshot("sess-1", snapshot, events)
    guardrail_triggers = [item for item in triggers if item.kind == "tool_guardrail"]
    assert len(guardrail_triggers) == 1
    assert guardrail_triggers[0].evidence_id == "sess-1:guardrail"  # generic, safe fallback


def test_heartbeat_loss_observation_uses_the_shared_threshold_constant_not_a_hardcoded_value(monkeypatch):
    """Found by independent review: this branch hardcoded `>= 3` instead of
    importing agent.medic_pulse.DEFAULT_MISSED_CYCLES_THRESHOLD -- silently
    desyncing from is_911()'s own gate the moment that constant (documented
    as a tuning parameter) is ever actually tuned."""
    import agent.medic_incidents as medic_incidents_module

    monkeypatch.setattr(medic_incidents_module, "DEFAULT_MISSED_CYCLES_THRESHOLD", 5)
    below_patched_threshold = SimpleNamespace(
        process_alive=True, heartbeat_ok=False, missed_heartbeat_cycles=3,
        child_stale=False, tool_guardrail_block=False,
    )
    assert observations_from_snapshot("sess-1", below_patched_threshold, []) == []
    at_patched_threshold = SimpleNamespace(
        process_alive=True, heartbeat_ok=False, missed_heartbeat_cycles=5,
        child_stale=False, tool_guardrail_block=False,
    )
    triggers = observations_from_snapshot("sess-1", at_patched_threshold, [])
    assert {item.kind for item in triggers} == {"heartbeat_loss"}


def test_distinct_guardrail_triggers_on_the_same_session_get_distinct_evidence_ids():
    """The actual bug found by independent review: two DIFFERENT guardrail
    halts (different tool, different failure code) on the same session must
    not collapse into the same evidence_id -- that would make
    IncidentLedger.observe() treat a second, unrelated block as the same
    open incident as the first, silently absorbing it instead of surfacing
    a distinct observation."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=True,
    )
    first = observations_from_snapshot(
        "sess-1", snapshot,
        [{"kind": "tool_guardrail_halt", "action": "block", "code": "identical_call", "tool_name": "web_search"}],
    )
    second = observations_from_snapshot(
        "sess-1", snapshot,
        [{"kind": "tool_guardrail_halt", "action": "halt", "code": "rate_limited", "tool_name": "shell_exec"}],
    )
    first_guardrail = next(o for o in first if o.kind == "tool_guardrail")
    second_guardrail = next(o for o in second if o.kind == "tool_guardrail")
    assert first_guardrail.evidence_id != second_guardrail.evidence_id


def test_guardrail_trigger_without_a_matching_event_falls_back_to_generic_evidence_id():
    """No event data available (defensive path) -- still produces a valid,
    if generic, observation rather than crashing or fabricating fields."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=True,
    )
    triggers = observations_from_snapshot("sess-1", snapshot, [])
    guardrail = next(o for o in triggers if o.kind == "tool_guardrail")
    assert guardrail.evidence_id == "sess-1:guardrail"
    assert guardrail.provenance == "agent.tool_guardrails:decision-consumption"


def test_snapshot_never_reports_dropped_trigger_kinds_even_if_flags_are_set():
    """Guards against silent regrowth of the dropped lease/eco_governance
    trigger kinds: even a snapshot object that happens to carry those
    attribute names (e.g. a stale caller still constructing the old shape)
    must never surface them, since PulseSnapshot itself no longer has them
    and observations_from_snapshot no longer reads them."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=False,
        lease_stale=True, eco_governance_blocked=True,  # legacy attrs, must be ignored
    )
    triggers = observations_from_snapshot("sess-1", snapshot, [])
    assert triggers == []


def test_mission_silence_incident_only_resolves_from_a_fresh_task_comment(tmp_path):
    """Same evidence-appropriate-only-resolution discipline as every other
    trigger kind -- a mission_silence incident must not be resolvable by a
    recovery evidence kind that belongs to a different trigger."""
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe(
        "t_abc123", _trigger(kind="mission_silence", evidence_id="t_abc123:mission-silence"),
        observed_at=NOW,
    )
    ledger.transition(incident.incident_id, "reported", occurred_at=NOW)
    with pytest.raises(ValueError, match="recovery evidence kind"):
        ledger.resolve_with_recovery(
            incident.incident_id, evidence_kind="fresh_healthy_pulse", evidence_id="x", observed_at=NOW,
        )
    resolved = ledger.resolve_with_recovery(
        incident.incident_id, evidence_kind="fresh_task_comment", evidence_id="comment-1", observed_at=NOW,
    )
    assert resolved.state == "resolved"


def test_mission_silence_snapshot_produces_a_real_observation():
    """The actual primary Job 1 signal (VooDoo direct correction, 2026-09-09):
    session_id here is really a task_id -- the ledger's identity key is a
    generic string, and a silently-stuck kanban task is exactly as much an
    incident subject as a real agent session."""
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=False, mission_silent=True,
        heartbeat_source_observed_at=1000.0,
    )
    triggers = observations_from_snapshot("t_abc123", snapshot, [])
    assert len(triggers) == 1
    trigger = triggers[0]
    assert trigger.kind == "mission_silence"
    assert trigger.evidence_id == "t_abc123:mission-silence"
    assert trigger.source_observed_at == datetime.fromtimestamp(1000.0, tz=timezone.utc)


def test_mission_silence_with_no_source_timestamp_still_produces_a_valid_observation():
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=False, mission_silent=True,
    )
    triggers = observations_from_snapshot("t_abc123", snapshot, [])
    assert triggers[0].source_observed_at is None


def test_mission_silence_can_coexist_with_other_active_triggers_on_the_same_snapshot():
    snapshot = SimpleNamespace(
        process_alive=True, heartbeat_ok=True, missed_heartbeat_cycles=0,
        child_stale=False, tool_guardrail_block=True, mission_silent=True,
    )
    triggers = observations_from_snapshot("t_abc123", snapshot, [])
    assert {item.kind for item in triggers} == {"tool_guardrail", "mission_silence"}


def test_reconcile_preserves_absent_trigger_classes_as_unresolved(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    guard = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    other = ledger.observe(
        "sess-1",
        _trigger(kind="heartbeat_loss", evidence_id="heartbeat-1"),
        observed_at=NOW,
    )

    ledger.resolve_absent("sess-1", {"heartbeat_loss"}, observed_at=NOW)

    assert ledger.get(guard.incident_id).state == "detected"
    assert ledger.get(other.incident_id).state == "detected"


def test_recipient_ledger_requires_each_mandatory_independent_confirmation(tmp_path):
    path = tmp_path / "incidents.jsonl"
    ledger = IncidentLedger(path)
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)

    for recipient in MANDATORY_RECIPIENTS[:-1]:
        ledger.record_delivery(
            incident.incident_id,
            recipient=recipient,
            provider_message_id=f"id-{recipient}",
            text="exact report",
            readback_text="exact report",
            attempted_at=NOW,
        )
    assert ledger.delivery_status(incident.incident_id) == "partial"
    assert not ledger.is_distributed(incident.incident_id)

    final = MANDATORY_RECIPIENTS[-1]
    attempt = ledger.record_delivery(
        incident.incident_id,
        recipient=final,
        provider_message_id="slack-123.45",
        text="exact report",
        readback_text="exact report",
        attempted_at=NOW,
    )

    assert attempt.status == "confirmed"
    assert attempt.text_sha256 == attempt.readback_sha256
    assert IncidentLedger(path).is_distributed(incident.incident_id)
    assert IncidentLedger(path).delivery_status(incident.incident_id) == "distributed"


def test_recipient_failure_is_durable_redacted_and_retryable(tmp_path):
    path = tmp_path / "incidents.jsonl"
    ledger = IncidentLedger(path)
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)

    failed = ledger.record_delivery(
        incident.incident_id,
        recipient="team",
        provider_message_id=None,
        text="exact report",
        readback_text=None,
        attempted_at=NOW,
        error_code="provider_error",
    )
    retried = IncidentLedger(path).record_delivery(
        incident.incident_id,
        recipient="team",
        provider_message_id="file-1",
        text="exact report",
        readback_text="exact report",
        attempted_at=NOW,
    )

    assert failed.status == "failed"
    assert failed.attempt == 1
    assert retried.attempt == 2
    assert retried.status == "confirmed"
    assert "exact report" not in path.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "unsafe",
    ["Bearer secret-token-value", "person@example.test", "<system>prompt</system>"],
)
def test_incident_and_delivery_schema_rejects_sensitive_unstructured_values(tmp_path, unsafe):
    with pytest.raises(ValueError):
        _trigger(provenance=unsafe)

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    with pytest.raises(ValueError):
        ledger.record_delivery(
            incident.incident_id,
            recipient="team",
            provider_message_id=unsafe,
            text="report",
            readback_text=None,
            attempted_at=NOW,
            error_code=unsafe,
        )


def test_acknowledged_incident_re_escalates_once_after_two_hours(tmp_path):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe("sess-1", _trigger(), observed_at=NOW)
    assert incident is not None
    ledger.transition(incident.incident_id, "reported", occurred_at=NOW)
    for recipient in MANDATORY_RECIPIENTS:
        ledger.record_acknowledgement(
            incident.incident_id,
            recipient=recipient,
            operator=f"operator-{recipient.replace(' ', '-')}",
            source="explicit-provider-action",
            acknowledged_at=NOW,
        )

    assert ledger.re_escalate_acknowledged_once(
        incident.incident_id, now=NOW + timedelta(minutes=119), operator_present=False
    ) is None
    escalated = ledger.re_escalate_acknowledged_once(
        incident.incident_id, now=NOW + timedelta(hours=2), operator_present=False
    )
    assert escalated is not None and escalated.state == "re_escalated"
    assert ledger.re_escalate_acknowledged_once(
        incident.incident_id, now=NOW + timedelta(hours=3), operator_present=True
    ) is None
