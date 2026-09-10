"""gateway.run._housekeeping_medic_tick -- the actual live-wiring point (ECO-2026-000074 rebuild,
2026-09-10).

This is thin glue over already-independently-tested pieces (is_medic_active, run_watcher_tick,
send_tier0_alert, hermes_state_registry.acquire/release_or_close, kanban's connect_closing) --
matching this codebase's own convention of not re-testing every housekeeping chore's internals
individually (see gateway/run.py's other _housekeeping_* functions, none of which have their own
dedicated test file; their real behavior is pinned at the function they call). What IS worth its
own test here is the one property that matters most for a chore now unconditionally registered in
the live gateway: the default-off gate must short-circuit BEFORE touching any real resource
(SessionDB registry, kanban DB, Slack) when MEDIC is not activated.
"""
from __future__ import annotations

from types import SimpleNamespace

from gateway.run import _housekeeping_medic_tick, _log_medic_tier0_outcome, _SessionDBReadProxy


def test_medic_tick_is_a_true_no_op_when_not_activated(monkeypatch):
    """The single most important safety property for an unconditionally-registered chore:
    when is_medic_active() is False, nothing else may run -- no SessionDB registry acquire, no
    kanban connection, no Slack send. Verified by NOT providing any of those (a real attempt to
    reach them would raise/fail loudly, since none are configured in this test)."""
    monkeypatch.setattr("gateway.medic_activation.is_medic_active", lambda runner: False)
    runner = SimpleNamespace(config=SimpleNamespace(medic={}))  # no medic config at all

    _housekeeping_medic_tick(runner, loop=None)  # must return immediately, no raise

    assert not hasattr(runner, "_medic_watcher_state")  # confirms the tick body never even started


class _FakeSessionDB:
    """Exposes both real SessionDB methods so the proxy's choice between them is observable."""

    def __init__(self, rows):
        self._rows = rows
        self.read_all_calls = []
        self.read_ctx_calls = 0

    def _read_all(self, sql, params=()):
        self.read_all_calls.append((sql, params))
        return self._rows

    def _read_ctx(self):
        self.read_ctx_calls += 1
        raise AssertionError("_read_ctx must never be used -- see the proxy's own docstring")


def test_session_db_read_proxy_uses_read_all_never_read_ctx():
    """Found by independent review: the original version held _read_ctx() open across the
    WHOLE tick (kanban I/O, ledger fsync) -- and _read_ctx's own fallback path can yield the
    WRITER connection under SessionDB's write lock, stalling every other state.db writer in the
    process for the tick's full duration. The fix uses _read_all (one bounded, complete read)
    instead; this pins that choice directly, not just indirectly via behavior."""
    fake_rows = [("s1", 1000.0)]
    fake_db = _FakeSessionDB(fake_rows)
    proxy = _SessionDBReadProxy(fake_db)

    result = proxy.execute("SELECT id, last_activity_at FROM sessions", ("param",))

    assert result.fetchall() == fake_rows
    assert fake_db.read_all_calls == [("SELECT id, last_activity_at FROM sessions", ("param",))]
    assert fake_db.read_ctx_calls == 0


def test_log_medic_tier0_outcome_logs_visibly_on_exception(caplog):
    """A raised exception from the scheduled coroutine must be logged at a
    VISIBLE level, not left to _housekeeping_chore's own DEBUG-only
    catch-all (which only wraps the SCHEDULING call, not this callback,
    which runs later, possibly on a different thread)."""
    import logging

    class _BoomFuture:
        def result(self):
            raise RuntimeError("boom")

    with caplog.at_level(logging.ERROR, logger="gateway.run"):
        _log_medic_tier0_outcome("medic-test-1", _BoomFuture())
    assert "medic-test-1" in caplog.text


def test_log_medic_tier0_outcome_logs_visibly_on_unconfirmed_voodoo_delivery(caplog):
    import logging
    from agent.medic_notify import Tier0Report

    class _RealFuture:
        def __init__(self, report):
            self._report = report

        def result(self):
            return self._report

    report = Tier0Report(
        incident_id="medic-test-2", voodoo_confirmed=False, team_confirmed=True,
        voodoo_error="send_failed",
    )
    with caplog.at_level(logging.ERROR, logger="gateway.run"):
        _log_medic_tier0_outcome("medic-test-2", _RealFuture(report))
    assert "medic-test-2" in caplog.text
    assert "send_failed" in caplog.text
