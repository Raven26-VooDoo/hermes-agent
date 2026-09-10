"""agent.medic_report -- Decision 7/8's 5W1H + CAR incident report (ECO-2026-000074, 2026-09-10).

Real IncidentLedger-produced Incident objects, real TierProgressStore history, real tmp_path
filesystem writes -- not mocked.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from agent.medic_incidents import IncidentLedger, TriggerObservation
from agent.medic_report import file_report, obsidian_vault_root, render_report, report_filename
from agent.medic_tier_progress import TierProgress

NOW = datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc)


def _incident(tmp_path, **overrides):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    values = dict(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_stuck:mission-silence", treatment_authority="report-only:no-process-action",
    )
    values.update(overrides)
    trigger = TriggerObservation(**values)
    return ledger.observe("t_stuck", trigger, observed_at=NOW)


def test_render_report_includes_the_established_5w1h_header_and_all_six_fields(tmp_path):
    incident = _incident(tmp_path)
    text = render_report(incident, [])

    assert text.startswith("MEDIC Decision 7 Incident Report\n")
    for field in ("Outcome:", "Trigger:", "Who:", "What:", "When:", "Where:", "Why:", "How:"):
        assert field in text


def test_render_report_includes_a_real_car_section(tmp_path):
    """Decision 8's own requirement -- a CAR paired with every report -- which the real,
    existing vault reports this format is modeled on never actually included."""
    incident = _incident(tmp_path)
    text = render_report(incident, [])

    assert "Corrective Action Report (CAR)" in text
    assert "Severity:" in text
    assert "Owner:" in text
    assert "Root cause:" in text
    assert "Recommended fix:" in text


def test_render_report_never_fabricates_a_root_cause_or_fix(tmp_path):
    """No persona invocation exists in this build -- must say so honestly,
    matching the real existing vault reports' own disclosure discipline,
    never invent a plausible-sounding diagnosis."""
    incident = _incident(tmp_path)
    text = render_report(incident, [])

    assert "not automatically determined" in text
    assert "no persona assessment was available" in text


def test_render_report_outcome_reflects_the_latest_tier_when_history_exists(tmp_path):
    incident = _incident(tmp_path)
    history = [
        TierProgress(incident_id=incident.incident_id, last_tier="tier1_skipped", last_tier_at=1000.0),
        TierProgress(incident_id=incident.incident_id, last_tier="tier2", last_tier_at=1060.0, tier2_target="oracle"),
    ]
    text = render_report(incident, history)

    assert "Outcome: tier2" in text
    assert "the team was paged" in text
    assert "oracle" in text
    assert "Severity: medium" in text
    assert "Owner: oracle" in text


def test_render_report_outcome_is_detected_when_no_tier_history_exists(tmp_path):
    incident = _incident(tmp_path)
    text = render_report(incident, [])
    assert "Outcome: detected" in text
    assert "How: no tier action attempted yet." in text


def test_render_report_severity_escalates_with_tier_reached(tmp_path):
    incident = _incident(tmp_path)
    hard_stop = [TierProgress(incident_id=incident.incident_id, last_tier="escalation_required", last_tier_at=1000.0)]
    text = render_report(incident, hard_stop)
    assert "Severity: critical" in text
    assert "Owner: VooDoo" in text  # no tier2_target ever recorded in this history


def test_report_filename_matches_the_real_existing_vault_naming_convention(tmp_path):
    incident = _incident(tmp_path)
    name = report_filename(incident, "escalation_required")
    assert name.startswith("2026-09-10_120000")
    assert "escalation_required" in name
    assert "mission silence" in name
    assert name.endswith(".md")


def test_report_filename_sanitizes_unsafe_characters():
    """A trigger_kind containing a filesystem-unsafe character must never
    reach a real path component -- e.g. a stray "/" could otherwise be
    misread as a directory separator."""
    from types import SimpleNamespace
    fake_incident = SimpleNamespace(
        detected_at=NOW, trigger_kind="weird/kind:with*chars", incident_id="medic-fake-1",
    )
    name = report_filename(fake_incident, "detected")
    trigger_component = name.rsplit(" — ", 2)[1]
    for bad_char in "/\\:*?\"<>|":
        assert bad_char not in trigger_component


def test_report_filename_includes_the_incident_id_no_collisions_across_same_second_same_trigger(tmp_path):
    """Found by independent review: real, confirmed data loss -- a single
    housekeeping tick opening several mission_silence incidents in the same
    second, same trigger kind, same director produced IDENTICAL filenames,
    so write_text silently overwrote all but the last report."""
    from datetime import datetime, timezone as tz
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    same_second = datetime(2026, 9, 10, 12, 0, tzinfo=tz.utc)
    trigger = TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="dummy", treatment_authority="report-only:no-process-action",
    )
    incident_a = ledger.observe("t_alpha", TriggerObservation(
        kind="mission_silence", provenance=trigger.provenance, evidence_id="t_alpha:mission-silence",
        treatment_authority=trigger.treatment_authority,
    ), observed_at=same_second)
    incident_b = ledger.observe("t_beta", TriggerObservation(
        kind="mission_silence", provenance=trigger.provenance, evidence_id="t_beta:mission-silence",
        treatment_authority=trigger.treatment_authority,
    ), observed_at=same_second)

    name_a = report_filename(incident_a, "detected")
    name_b = report_filename(incident_b, "detected")
    assert name_a != name_b


def test_obsidian_vault_root_none_when_no_real_directory_exists(tmp_path, monkeypatch):
    monkeypatch.setenv("OBSIDIAN_VAULT_PATH", str(tmp_path / "does-not-exist"))
    assert obsidian_vault_root() is None


def test_obsidian_vault_root_resolves_a_real_configured_directory(tmp_path, monkeypatch):
    vault = tmp_path / "real-vault"
    (vault / "03 Areas").mkdir(parents=True)
    monkeypatch.setenv("OBSIDIAN_VAULT_PATH", str(vault))
    assert obsidian_vault_root() == vault


def test_obsidian_vault_root_none_when_directory_exists_but_lacks_03_areas(tmp_path, monkeypatch):
    """Found by independent review: on this exact install, the bare fallback
    path (~/Documents/Obsidian Vault) happens to already exist as an
    UNRELATED real directory (missing this install's own real vault-name
    path segment) -- a bare is_dir() check would have silently created a
    second, bogus MEDIC Responses tree beside the real vault, with every
    report landing somewhere VooDoo would never look."""
    vault = tmp_path / "looks-like-a-vault-but-isnt"
    vault.mkdir()  # exists, but has no real "03 Areas" subfolder
    monkeypatch.setenv("OBSIDIAN_VAULT_PATH", str(vault))
    assert obsidian_vault_root() is None


def test_obsidian_vault_root_expands_a_literal_tilde(tmp_path, monkeypatch):
    """Found by independent review: without .expanduser(), a literal
    '~'-prefixed OBSIDIAN_VAULT_PATH value (a real, plausible way to set an
    env var) resolved to a path that never exists, silently disabling
    filing entirely."""
    home_relative = Path.home() / "medic-report-test-vault-tmp"
    try:
        (home_relative / "03 Areas").mkdir(parents=True, exist_ok=True)
        monkeypatch.setenv("OBSIDIAN_VAULT_PATH", "~/medic-report-test-vault-tmp")
        assert obsidian_vault_root() == home_relative
    finally:
        import shutil
        shutil.rmtree(home_relative, ignore_errors=True)


def test_file_report_writes_a_real_file_under_the_established_directory_structure(tmp_path, monkeypatch):
    vault = tmp_path / "vault"
    vault.mkdir()
    incident = _incident(tmp_path)

    path = file_report(incident, [], director="quality", vault_root=vault)

    assert path is not None
    assert path.exists()
    assert path.parent == vault / "03 Areas" / "MEDIC Responses" / "quality"
    assert "MEDIC Decision 7 Incident Report" in path.read_text(encoding="utf-8")


def test_file_report_defaults_to_default_director_when_none_given(tmp_path):
    vault = tmp_path / "vault"
    vault.mkdir()
    incident = _incident(tmp_path)

    path = file_report(incident, [], vault_root=vault)

    assert path.parent == vault / "03 Areas" / "MEDIC Responses" / "DEFAULT"


def test_file_report_a_traversal_director_cannot_escape_the_medic_responses_tree(tmp_path):
    """Found by independent review: a caller-supplied director value of
    '..' (e.g. a real kanban task's own assignee column) must never resolve
    a report outside the intended 03 Areas/MEDIC Responses/ directory."""
    vault = tmp_path / "vault"
    vault.mkdir()
    incident = _incident(tmp_path)

    path = file_report(incident, [], director="..", vault_root=vault)

    assert path is not None
    medic_responses = vault / "03 Areas" / "MEDIC Responses"
    assert medic_responses in path.parents
    assert path.parent == medic_responses / "unknown"


def test_sanitize_filename_component_strips_control_characters_including_nul():
    """Found by independent review: a NUL byte reaching Path.mkdir() raises
    ValueError('embedded null byte'), silently swallowed by file_report's
    own broad except -- must never reach the filesystem call at all."""
    from agent.medic_report import _sanitize_filename_component
    assert "\x00" not in _sanitize_filename_component("bad\x00director")
    assert "\x1f" not in _sanitize_filename_component("bad\x1fdirector")


def test_file_report_a_director_with_a_nul_byte_does_not_raise_and_still_files(tmp_path):
    vault = tmp_path / "vault"
    vault.mkdir()
    incident = _incident(tmp_path)

    path = file_report(incident, [], director="bad\x00director", vault_root=vault)  # must not raise

    assert path is not None
    assert path.exists()


def test_file_report_returns_none_when_the_vault_is_unreachable_never_raises(tmp_path):
    incident = _incident(tmp_path)
    path = file_report(incident, [], vault_root=tmp_path / "does-not-exist-at-all")
    assert path is None


def test_file_report_never_raises_on_a_write_failure(tmp_path, monkeypatch):
    vault = tmp_path / "vault"
    vault.mkdir()
    incident = _incident(tmp_path)

    def _boom(*a, **k):
        raise OSError("disk full")
    monkeypatch.setattr("pathlib.Path.write_text", _boom)

    path = file_report(incident, [], director="quality", vault_root=vault)  # must not raise
    assert path is None


def test_file_report_does_not_leave_a_stray_empty_directory_on_a_write_failure(tmp_path, monkeypatch):
    """Found by independent review: the render-before-mkdir reordering only
    closed the RENDER-failure case -- a write failure still left an empty
    director directory behind."""
    vault = tmp_path / "vault"
    vault.mkdir()
    incident = _incident(tmp_path)

    def _boom(*a, **k):
        raise OSError("disk full")
    monkeypatch.setattr("pathlib.Path.write_text", _boom)

    file_report(incident, [], director="quality", vault_root=vault)

    assert not (vault / "03 Areas" / "MEDIC Responses" / "quality").exists()


def test_file_report_never_removes_a_director_directory_that_already_existed(tmp_path, monkeypatch):
    """The cleanup must only remove a directory THIS call created -- never
    touch a real, pre-existing director folder just because a later write
    happened to fail."""
    vault = tmp_path / "vault"
    existing_dir = vault / "03 Areas" / "MEDIC Responses" / "quality"
    existing_dir.mkdir(parents=True)
    (existing_dir / "older-report.md").write_text("pre-existing content", encoding="utf-8")
    incident = _incident(tmp_path)

    def _boom(*a, **k):
        raise OSError("disk full")
    monkeypatch.setattr("pathlib.Path.write_text", _boom)

    file_report(incident, [], director="quality", vault_root=vault)

    assert existing_dir.is_dir()
    assert (existing_dir / "older-report.md").exists()
