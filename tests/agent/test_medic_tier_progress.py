"""agent.medic_tier_progress -- durable Decision 10 tier tracking (ECO-2026-000074, 2026-09-10).

Real files, real fcntl locking -- same discipline as test_medic_incidents.py's own IncidentLedger
tests, not mocked.
"""
from __future__ import annotations

import hashlib

import pytest

from agent.medic_tier_progress import TierProgress, TierProgressStore


def test_get_on_a_fresh_incident_returns_the_nothing_attempted_default(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    progress = store.get("medic-inc-1")
    assert progress == TierProgress(incident_id="medic-inc-1")
    assert progress.last_tier is None
    assert progress.last_tier_at is None


def test_record_and_get_round_trip(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    recorded = store.record("medic-inc-1", "tier1", at=1000.0)
    assert recorded.last_tier == "tier1"
    assert recorded.last_tier_at == 1000.0

    fetched = store.get("medic-inc-1")
    assert fetched == recorded


def test_get_returns_the_most_recent_record_not_the_first(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    store.record("medic-inc-1", "tier1_skipped", at=1000.0)
    store.record("medic-inc-1", "tier2", at=1060.0, target="oracle")
    store.record("medic-inc-1", "tier3", at=2860.0)

    progress = store.get("medic-inc-1")
    assert progress.last_tier == "tier3"
    assert progress.last_tier_at == 2860.0


def test_history_returns_every_transition_in_order(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    store.record("medic-inc-1", "tier1_skipped", at=1000.0)
    store.record("medic-inc-1", "tier2", at=1060.0, target="oracle")
    store.record("medic-inc-1", "tier3", at=2860.0)

    history = store.history("medic-inc-1")

    assert [h.last_tier for h in history] == ["tier1_skipped", "tier2", "tier3"]
    assert history[1].tier2_target == "oracle"


def test_history_is_empty_for_an_unknown_incident(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    assert store.history("medic-inc-never-seen") == []


def test_history_does_not_mix_different_incidents(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    store.record("medic-inc-1", "tier1_skipped", at=1000.0)
    store.record("medic-inc-2", "tier1_skipped", at=1000.0)
    store.record("medic-inc-1", "tier2", at=1060.0, target="oracle")

    assert [h.last_tier for h in store.history("medic-inc-1")] == ["tier1_skipped", "tier2"]
    assert [h.last_tier for h in store.history("medic-inc-2")] == ["tier1_skipped"]


def test_different_incidents_are_tracked_independently(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    store.record("medic-inc-1", "tier1", at=1000.0)
    store.record("medic-inc-2", "tier2", at=1000.0, target="oracle")

    assert store.get("medic-inc-1").last_tier == "tier1"
    assert store.get("medic-inc-2").last_tier == "tier2"
    assert store.get("medic-inc-3") == TierProgress(incident_id="medic-inc-3")  # never recorded


def test_target_is_preserved_and_round_trips(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    store.record("medic-inc-1", "tier2", at=1000.0, target="oracle")
    assert store.get("medic-inc-1").tier2_target == "oracle"


def test_record_rejects_an_invalid_tier(tmp_path):
    store = TierProgressStore(tmp_path / "tier-progress.jsonl")
    with pytest.raises(ValueError, match="invalid tier"):
        store.record("medic-inc-1", "not-a-real-tier", at=1000.0)


def test_a_corrupt_line_fails_closed_without_rewriting_history(tmp_path):
    path = tmp_path / "tier-progress.jsonl"
    store = TierProgressStore(path)
    store.record("medic-inc-1", "tier1", at=1000.0)
    with path.open("a", encoding="utf-8") as handle:
        handle.write("{corrupt-json\n")
    before = hashlib.sha256(path.read_bytes()).hexdigest()

    with pytest.raises(RuntimeError, match="tier progress store corrupt"):
        store.get("medic-inc-1")

    assert hashlib.sha256(path.read_bytes()).hexdigest() == before  # never silently rewritten


def test_default_tier_progress_store_points_under_hermes_home(tmp_path, monkeypatch):
    from agent.medic_tier_progress import default_tier_progress_store

    monkeypatch.setattr("agent.medic_tier_progress.get_hermes_home", lambda: tmp_path)
    store = default_tier_progress_store()
    assert store.path == tmp_path / "medic" / "tier-progress.jsonl"
