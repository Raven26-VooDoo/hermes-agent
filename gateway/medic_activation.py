"""MEDIC's activation gate (ECO-2026-000074 rebuild, 2026-09-10).

Decision 6: the watcher tick only performs real incident-ledger writes and Tier 0-3 actions when
explicitly activated -- never by default, never implied by tests passing. Two independent
conditions must BOTH hold:

1. ``medic.enabled`` is explicitly ``True`` in gateway config -- the same default-off convention
   every other opt-in gateway feature in this codebase uses.
2. The MEDIC profile's own on-disk identity (``SOUL.md`` + ``workspace/AGENTS.md`` content) matches
   a SHA-256 manifest hash pinned in that same config, alongside ``enabled``.

This second condition is the "cryptographic envelope" VooDoo's own locked design doc calls for
(Decision 6) and the plan's own build-order decision to keep it. It is NOT a security boundary
against a malicious actor -- anyone with filesystem access to edit the profile could edit the
pinned hash in config too. It is an integrity/drift guard: if MEDIC's own instructions were edited
(accidentally, or by another automated process -- e.g. a stray kanban worker touching the wrong
profile) since an operator last reviewed and pinned the hash, activation fails closed rather than
running an ACTIVE incident-response system (one that can terminate real processes and page real
directors) against unreviewed instructions.

Ported from ``archive/candidate-medic-production-r6``'s ``ProfileBinding.verify()`` concept
(``gateway/medic_service.py``, commit ``cebe3d6fd6``, never merged to ``main``) -- the hashing
scheme is reused near-verbatim (real, already-reasoned-through: hash each file, then hash the
sorted projection, so which file changed is still forensically visible from the intermediate
values, not just "something changed"). The wiring around it is rebuilt fresh against this
rebuild's own config surface, not the abandoned candidate's own ``MedicProductionConfig`` /
``ProductionIncident`` model (which re-derives kanban worker staleness itself -- explicitly out of
scope for this rebuild; see the plan doc's Overlap-resolution section).
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

# The two files that actually define MEDIC's behavior -- everything else in its profile directory
# (cache, sessions, logs, sandboxes) is runtime state, not instructions, and is deliberately
# excluded from the hash so normal operation never invalidates activation.
_MANIFEST_FILES = ("SOUL.md", "workspace/AGENTS.md")


@dataclass(frozen=True)
class ProfileManifest:
    """SHA-256 over MEDIC's own SOUL.md + workspace/AGENTS.md content."""

    root: Path
    pinned_sha256: str

    def verify(self) -> bool:
        actual = compute_manifest_hash(self.root)
        return actual is not None and actual == self.pinned_sha256


def compute_manifest_hash(root: Path) -> Optional[str]:
    """The real hash for the CURRENT on-disk profile at ``root``.

    ``None`` if either manifest file is missing OR unreadable -- an incomplete or inaccessible
    profile can never verify, not "verifies against an empty projection." This is what an operator
    runs to get the value they pin into config after actually reviewing the profile content; this
    module never invents or guesses a hash on its own.
    """
    try:
        root = Path(root)
        paths = [root / name for name in _MANIFEST_FILES]
        if not all(path.is_file() for path in paths):
            return None
        # The whole read is guarded, not just the is_file() check -- found by independent review:
        # a real permissions error, or the file being removed in the window between is_file() and
        # read_bytes(), must fail closed the same as a missing file, never propagate uncaught out
        # of an activation check.
        projection = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in zip(_MANIFEST_FILES, paths)}
        return hashlib.sha256(json.dumps(projection, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    except (OSError, TypeError, ValueError):
        # TypeError/ValueError: Path(root) itself raises for a non-str/non-PathLike config value
        # (e.g. an int) -- a malformed config must fail closed here too, not just at the
        # is_medic_active() call site (compute_manifest_hash is also a public entry point an
        # operator could call directly).
        return None


def _medic_config_dict(runner: Any) -> dict:
    """The ``medic`` config section off a ``GatewayRunner``-shaped object (duck-typed, not
    imported directly -- ``gateway/config.py``'s own ``GatewayConfig.medic`` field)."""
    raw = getattr(runner, "config", None)
    medic = getattr(raw, "medic", None) if raw is not None else None
    return medic if isinstance(medic, dict) else {}


def is_medic_active(runner: Any) -> bool:
    """True only when BOTH the explicit opt-in flag and the profile-integrity hash verify.

    Fails closed on anything ambiguous -- a missing ``medic`` config section, a missing/relocated
    profile directory, a hash mismatch, a non-string pinned hash -- never assumes activation from
    partial or malformed config. ``runner`` is duck-typed (only ``.config.medic`` is read), so this
    can be exercised against a real ``GatewayRunner`` or a plain test double with the same shape.
    """
    cfg = _medic_config_dict(runner)
    if cfg.get("enabled") is not True:
        return False
    pinned = cfg.get("profile_manifest_sha256")
    profile_root = cfg.get("profile_root")
    # isinstance(profile_root, str), not just a truthiness check -- found by independent review:
    # Path(profile_root) itself raises TypeError for a non-str/non-PathLike config value (e.g. an
    # int), which would have propagated straight out of this "fails closed" gate uncaught.
    if not isinstance(pinned, str) or not pinned.strip() or not isinstance(profile_root, str) or not profile_root.strip():
        return False
    return ProfileManifest(root=Path(profile_root), pinned_sha256=pinned).verify()
