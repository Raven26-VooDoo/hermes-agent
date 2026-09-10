"""gateway.medic_activation -- Decision 6's activation gate (ECO-2026-000074 rebuild, 2026-09-10).

Real files on a real tmp_path profile directory, not mocked hashing -- the hash itself is the
whole point of this module.
"""
from __future__ import annotations

from types import SimpleNamespace

from gateway.medic_activation import ProfileManifest, compute_manifest_hash, is_medic_active


def _real_profile(tmp_path, *, soul="You are MEDIC.", agents="Follow the MEDIC playbook."):
    root = tmp_path / "medic-profile"
    (root / "workspace").mkdir(parents=True)
    (root / "SOUL.md").write_text(soul, encoding="utf-8")
    (root / "workspace" / "AGENTS.md").write_text(agents, encoding="utf-8")
    return root


def _runner(**medic_cfg):
    return SimpleNamespace(config=SimpleNamespace(medic=medic_cfg))


def test_compute_manifest_hash_is_a_real_deterministic_sha256_over_both_files(tmp_path):
    root = _real_profile(tmp_path)
    first = compute_manifest_hash(root)
    second = compute_manifest_hash(root)
    assert first is not None
    assert first == second
    assert len(first) == 64  # real hex-encoded sha256 digest length


def test_compute_manifest_hash_changes_when_either_file_changes(tmp_path):
    root = _real_profile(tmp_path)
    original = compute_manifest_hash(root)
    (root / "SOUL.md").write_text("You are MEDIC, but edited.", encoding="utf-8")
    assert compute_manifest_hash(root) != original


def test_compute_manifest_hash_is_none_when_a_manifest_file_is_missing(tmp_path):
    root = tmp_path / "incomplete-profile"
    root.mkdir()
    (root / "SOUL.md").write_text("only half a profile", encoding="utf-8")
    assert compute_manifest_hash(root) is None


def test_profile_manifest_verify_matches_a_real_pinned_hash(tmp_path):
    root = _real_profile(tmp_path)
    pinned = compute_manifest_hash(root)
    assert ProfileManifest(root=root, pinned_sha256=pinned).verify() is True


def test_profile_manifest_verify_fails_closed_on_a_stale_pinned_hash(tmp_path):
    """The actual integrity-drift case this module exists for: the profile was
    edited after the hash was pinned."""
    root = _real_profile(tmp_path)
    stale_pin = compute_manifest_hash(root)
    (root / "workspace" / "AGENTS.md").write_text("a different playbook now", encoding="utf-8")
    assert ProfileManifest(root=root, pinned_sha256=stale_pin).verify() is False


def test_is_medic_active_true_only_with_a_real_matching_config(tmp_path):
    root = _real_profile(tmp_path)
    pinned = compute_manifest_hash(root)
    runner = _runner(enabled=True, profile_root=str(root), profile_manifest_sha256=pinned)
    assert is_medic_active(runner) is True


def test_is_medic_active_false_when_not_explicitly_enabled(tmp_path):
    root = _real_profile(tmp_path)
    pinned = compute_manifest_hash(root)
    runner = _runner(enabled=False, profile_root=str(root), profile_manifest_sha256=pinned)
    assert is_medic_active(runner) is False


def test_is_medic_active_false_when_enabled_is_truthy_but_not_literally_true(tmp_path):
    """Fails closed on '1'/1/'yes' -- only the literal boolean True activates a
    system that can terminate real processes and page real directors."""
    root = _real_profile(tmp_path)
    pinned = compute_manifest_hash(root)
    for truthy in ("1", 1, "yes", "true"):
        runner = _runner(enabled=truthy, profile_root=str(root), profile_manifest_sha256=pinned)
        assert is_medic_active(runner) is False


def test_is_medic_active_false_with_no_medic_config_section_at_all():
    runner = SimpleNamespace(config=SimpleNamespace())  # no .medic attribute at all
    assert is_medic_active(runner) is False


def test_is_medic_active_false_when_medic_config_is_not_a_dict():
    runner = SimpleNamespace(config=SimpleNamespace(medic="not-a-dict"))
    assert is_medic_active(runner) is False


def test_is_medic_active_false_on_a_hash_mismatch_real_drift_case(tmp_path):
    root = _real_profile(tmp_path)
    pinned = compute_manifest_hash(root)
    runner = _runner(enabled=True, profile_root=str(root), profile_manifest_sha256=pinned)
    assert is_medic_active(runner) is True  # sanity: starts active

    (root / "SOUL.md").write_text("a rogue edit to MEDIC's own instructions", encoding="utf-8")
    assert is_medic_active(runner) is False  # fails closed the moment the profile drifts


def test_is_medic_active_false_when_profile_root_missing_entirely(tmp_path):
    runner = _runner(enabled=True, profile_root=str(tmp_path / "does-not-exist"), profile_manifest_sha256="x" * 64)
    assert is_medic_active(runner) is False


def test_is_medic_active_false_when_pinned_hash_is_missing_or_blank(tmp_path):
    root = _real_profile(tmp_path)
    for blank in (None, "", "   "):
        runner = _runner(enabled=True, profile_root=str(root), profile_manifest_sha256=blank)
        assert is_medic_active(runner) is False


def test_is_medic_active_false_when_profile_root_is_missing_from_config(tmp_path):
    root = _real_profile(tmp_path)
    pinned = compute_manifest_hash(root)
    runner = _runner(enabled=True, profile_manifest_sha256=pinned)  # no profile_root at all
    assert is_medic_active(runner) is False


def test_is_medic_active_false_not_raised_on_a_non_string_profile_root(tmp_path):
    """Found by independent review: Path(profile_root) itself raises
    TypeError for a non-str/non-PathLike config value (e.g. a malformed
    config that ends up with an int) -- must fail closed like any other
    malformed config, never propagate out of this "fails closed" gate."""
    pinned = "x" * 64
    for malformed_root in (12345, ["not", "a", "path"], {"nope": True}):
        runner = _runner(enabled=True, profile_root=malformed_root, profile_manifest_sha256=pinned)
        assert is_medic_active(runner) is False  # must not raise


def test_compute_manifest_hash_none_not_raised_on_a_non_string_root():
    for malformed_root in (12345, ["not", "a", "path"]):
        assert compute_manifest_hash(malformed_root) is None  # must not raise


def test_compute_manifest_hash_none_when_a_manifest_file_is_unreadable(tmp_path):
    """Found by independent review: the original version guarded only the
    is_file() check, not the actual read_bytes() call -- a real permissions
    error (or a file removed in the window between the two) must fail
    closed the same as a missing file, never propagate uncaught."""
    root = _real_profile(tmp_path)
    soul_path = root / "SOUL.md"
    soul_path.chmod(0o000)
    try:
        assert compute_manifest_hash(root) is None  # must not raise
    finally:
        soul_path.chmod(0o644)  # restore so tmp_path cleanup can remove it


# ── real config.yaml -> GatewayConfig.medic -> is_medic_active, end to end ──

def test_medic_config_section_loads_from_a_real_config_yaml(tmp_path, monkeypatch):
    """gateway/config_loader.py's _TOPLEVEL_BRIDGE is an explicit allowlist --
    a top-level config.yaml key is silently dropped unless bridged here, the
    same real gap #66630 (regression test elsewhere in this suite) already
    documents for other sections. Confirms "medic:" is actually wired
    end-to-end through the real load_gateway_config(), not just accepted by
    GatewayConfig.from_dict() in isolation."""
    from gateway.config import load_gateway_config

    root = _real_profile(tmp_path)
    pinned = compute_manifest_hash(root)
    hermes_home = tmp_path / ".hermes"
    hermes_home.mkdir()
    (hermes_home / "config.yaml").write_text(
        "medic:\n"
        "  enabled: true\n"
        f"  profile_root: {root}\n"
        f"  profile_manifest_sha256: {pinned}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))

    config = load_gateway_config()

    assert config.medic == {
        "enabled": True, "profile_root": str(root), "profile_manifest_sha256": pinned,
    }
    runner = SimpleNamespace(config=config)
    assert is_medic_active(runner) is True  # the real, full end-to-end gate


def test_medic_config_defaults_to_empty_and_stays_inactive_with_no_config_yaml(tmp_path, monkeypatch):
    from gateway.config import load_gateway_config

    hermes_home = tmp_path / ".hermes"
    hermes_home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))

    config = load_gateway_config()

    assert config.medic == {}
    assert is_medic_active(SimpleNamespace(config=config)) is False
