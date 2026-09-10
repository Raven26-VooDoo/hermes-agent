"""agent.medic_notify -- Decision 7's Tier 0 immediate alert (ECO-2026-000074 rebuild, 2026-09-10).

Real IncidentLedger (tmp_path JSONL), real kanban DB (HERMES_KANBAN_DB + kb.init_db(), the
established real-DB pattern used throughout this codebase's kanban test suite), and a fake
runner/adapter pair built to match the REAL _home_channel_transports/_send_home_channel_message/
DeliveryTransport.send contracts exactly (verified against gateway/run_notifications.py and
gateway/delivery.py directly) -- not a loose mock.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from agent.medic_incidents import IncidentLedger, TriggerObservation
from agent.medic_notify import send_tier0_alert, tier0_alert_text
from gateway.config import HomeChannel, Platform
from gateway.platforms.base import SendResult

NOW = datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc)


def _trigger(kind="heartbeat_loss", evidence_id="hb-1"):
    return TriggerObservation(
        kind=kind, provenance="hermes_state.sessions.last_active", evidence_id=evidence_id,
        treatment_authority="report-only:no-process-action",
    )


def _incident(tmp_path, **kwargs):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe("top1", _trigger(**kwargs) if kwargs else _trigger(), observed_at=NOW)
    return ledger, incident


class _FakeSlackResponse:
    """Matches the REAL slack_sdk AsyncSlackResponse shape: mapping-like via a `.data` dict
    attribute, but NOT itself a `dict` (isinstance(response, dict) is False) -- found by a second
    independent review round: a fake that returned a plain dict for `raw_response` masked a real
    bug (an isinstance(raw_response, dict) gate that's always False in production), since the fake
    didn't actually match the real contract it claimed to."""

    def __init__(self, data: dict):
        self.data = data


class _FakeAdapter:
    """Matches SlackAdapter's real .send()/.medic_read_back() contract exactly."""

    def __init__(self, *, message_id="1000.001", send_succeeds=True, send_raises=False,
                 send_error=None, read_back_text=None, read_back_raises=False,
                 raw_response_channel=None, read_back_by_channel=None):
        self.sent = []
        self.read_back_calls = []
        self._message_id = message_id
        self._send_succeeds = send_succeeds
        self._send_raises = send_raises
        self._send_error = send_error
        self._read_back_text = read_back_text
        self._read_back_raises = read_back_raises
        self._raw_response_channel = raw_response_channel
        self._read_back_by_channel = read_back_by_channel or {}

    async def send(self, chat_id, content, metadata=None):
        self.sent.append((chat_id, content, metadata))
        if self._send_raises:
            raise RuntimeError("adapter blew up")
        if not self._send_succeeds:
            return SendResult(success=False, error=self._send_error or "rate_limited")
        raw_response = (
            _FakeSlackResponse({"channel": self._raw_response_channel}) if self._raw_response_channel else None
        )
        return SendResult(success=True, message_id=self._message_id, raw_response=raw_response)

    async def medic_read_back(self, *, chat_id, message_id, thread_id=None, team_id=None):
        self.read_back_calls.append(chat_id)
        if self._read_back_raises:
            raise RuntimeError("read-back blew up")
        if self._read_back_by_channel:
            return self._read_back_by_channel.get(chat_id)
        return self._read_back_text


class _FakeTransport:
    """Matches gateway.delivery.DeliveryTransport.send's real signature exactly."""

    def __init__(self, adapter):
        self.adapter = adapter

    async def send(self, logical_platform, chat_id, content, metadata=None):
        return await self.adapter.send(chat_id, content, metadata=metadata)


class _FakeRunner:
    """Matches GatewayRunner._home_channel_transports/_send_home_channel_message's real
    contracts exactly (verified against gateway/run_notifications.py)."""

    def __init__(self, channels):
        self._channels = channels  # list of (platform, home, transport)
        self.bonus_sends = []

    def _home_channel_transports(self):
        for platform, home, transport in self._channels:
            yield platform, None, home, transport

    async def _send_home_channel_message(self, platform, home, transport, message, failure_fmt):
        """Mirrors the REAL method's own try/except -- a transport exception is caught and
        logged here, not left to propagate (gateway/run_notifications.py's actual behavior)."""
        self.bonus_sends.append((platform, home.chat_id, message))
        try:
            result = await transport.send(platform, str(home.chat_id), message, metadata=None)
        except Exception:
            return False
        return getattr(result, "success", False)


def _slack_channel(adapter, *, thread_id=None, scope_id="T1"):
    home = HomeChannel(platform=Platform.SLACK, chat_id="C1", name="VooDoo DM", thread_id=thread_id, scope_id=scope_id)
    return Platform.SLACK, home, _FakeTransport(adapter)


# ── tier0_alert_text: pure, minimal, never predictive ──

def test_tier0_alert_text_names_the_agent_the_trigger_and_that_medic_is_responding(tmp_path):
    _, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    assert "top1" in text
    assert "lost its heartbeat" in text
    assert "MEDIC is responding" in text
    assert incident.incident_id in text


def test_tier0_alert_text_never_guesses_which_tier_will_resolve_it(tmp_path):
    """Decision 7's own locked content rule -- must not predict an escalation
    outcome that genuinely isn't known yet at Tier 0 time."""
    _, incident = _incident(tmp_path)
    text = tier0_alert_text(incident).lower()
    for word in ("tier 1", "tier 2", "tier 3", "escalat", "resolved", "stabilized"):
        assert word not in text


# ── tier0_alert_text: mission_silence active-worker vs blocked-attention framing
# (t_b95821c1, ULTRON design decision -- real blocked/no-current-run tasks were misrouted as
# "an unreachable ACTIVE worker" needing revival) ──

def test_mission_silence_active_worker_gets_the_active_wording(tmp_path):
    _, incident = _incident(tmp_path, kind="mission_silence", evidence_id="ms-1")
    text = tier0_alert_text(incident, is_active_worker=True)
    assert "has gone silent on an active task" in text


def test_mission_silence_non_active_worker_gets_the_blocked_attention_wording(tmp_path):
    _, incident = _incident(tmp_path, kind="mission_silence", evidence_id="ms-2")
    text = tier0_alert_text(incident, is_active_worker=False)
    assert "has gone silent on an active task" not in text
    assert "blocked" in text.lower()
    assert "not necessarily an active worker" in text


def test_mission_silence_unknown_active_worker_status_gets_the_safe_wording(tmp_path):
    """None (couldn't determine) must get the SAME safe wording as False -- never default to
    the more alarming 'active worker' framing when uncertain."""
    _, incident = _incident(tmp_path, kind="mission_silence", evidence_id="ms-3")
    text_none = tier0_alert_text(incident, is_active_worker=None)
    text_false = tier0_alert_text(incident, is_active_worker=False)
    assert text_none == text_false


def test_non_mission_silence_trigger_is_unaffected_by_is_active_worker(tmp_path):
    """is_active_worker only matters for mission_silence -- every other trigger kind's wording
    must be untouched by this parameter."""
    _, incident = _incident(tmp_path)  # default kind="heartbeat_loss"
    assert tier0_alert_text(incident, is_active_worker=True) == tier0_alert_text(incident, is_active_worker=False)
    assert tier0_alert_text(incident) == tier0_alert_text(incident, is_active_worker=None)


# ── send_tier0_alert: VooDoo's copy ──

@pytest.mark.asyncio
async def test_voodoo_copy_confirmed_on_an_exact_readback_match(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text)  # provider echoes back the exact real text
    runner = _FakeRunner([_slack_channel(adapter)])

    report = await send_tier0_alert(runner, ledger, incident)

    assert report.voodoo_confirmed is True
    assert report.voodoo_error is None
    delivery = next(d for d in ledger.delivery_attempts(incident.incident_id) if d.recipient == "VooDoo Slack")
    assert delivery.status == "confirmed"
    assert delivery.provider_message_id == "1000.001"


@pytest.mark.asyncio
async def test_voodoo_copy_not_confirmed_on_a_readback_mismatch(tmp_path, monkeypatch):
    """The real point of read-back verification: a send receipt alone is not
    proof of correct delivery."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    adapter = _FakeAdapter(read_back_text="a completely different message")
    runner = _FakeRunner([_slack_channel(adapter)])

    report = await send_tier0_alert(runner, ledger, incident)

    assert report.voodoo_confirmed is False
    delivery = next(d for d in ledger.delivery_attempts(incident.incident_id) if d.recipient == "VooDoo Slack")
    assert delivery.status == "failed"


@pytest.mark.asyncio
async def test_voodoo_copy_error_when_no_slack_home_channel_is_configured(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    runner = _FakeRunner([])  # no home channels at all

    report = await send_tier0_alert(runner, ledger, incident)

    assert report.voodoo_confirmed is False
    assert report.voodoo_error == "no_slack_home_channel_configured"


@pytest.mark.asyncio
async def test_voodoo_copy_survives_an_adapter_exception_without_raising(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    adapter = _FakeAdapter(send_raises=True)
    runner = _FakeRunner([_slack_channel(adapter)])

    report = await send_tier0_alert(runner, ledger, incident)  # must not raise

    assert report.voodoo_confirmed is False
    assert report.voodoo_error == "send_exception"


@pytest.mark.asyncio
async def test_a_real_shaped_slack_error_message_does_not_crash_the_whole_alert(tmp_path, monkeypatch):
    """Found by independent review: a real SlackApiError's str() routinely
    contains parens/braces/quotes/newlines that IncidentLedger's own
    _SAFE_LEDGER_VALUE regex rejects outright -- passing that raw text as
    error_code made record_delivery() itself raise ValueError, uncaught,
    skipping the team/ULTRON dispatch entirely and defeating this whole
    function's "never raises" claim."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    unsafe_error = (
        "The request to the Slack API failed. (url: https://slack.com/api/chat.postMessage)\n"
        "The server responded with: {'ok': False, 'error': 'channel_not_found'}"
    )
    adapter = _FakeAdapter(send_succeeds=False, send_error=unsafe_error)
    runner = _FakeRunner([_slack_channel(adapter)])

    report = await send_tier0_alert(runner, ledger, incident)  # must not raise

    assert report.voodoo_confirmed is False
    assert report.voodoo_error == "send_failed"  # a fixed, safe code -- never the raw provider text
    assert report.team_confirmed is True  # team/ULTRON dispatch still ran, not skipped


@pytest.mark.asyncio
async def test_dm_readback_queries_the_resolved_channel_not_the_original_user_id(tmp_path, monkeypatch):
    """Found by independent review: SlackAdapter.send() resolves a bare
    user/DM id (e.g. 'U0123') to its actual conversation id (e.g. 'D0123')
    internally before posting, but that resolved id was never passed back
    to the read-back call -- read-back was querying the WRONG channel for
    every DM home channel. The real chat.postMessage response payload
    (raw_response) carries the actual resolved "channel"."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    # The adapter internally resolved "U0123" -> "D0123"; the read-back must be queried against
    # D0123 (only known via raw_response["channel"]), not the original U0123 home.chat_id.
    adapter = _FakeAdapter(raw_response_channel="D0123", read_back_by_channel={"D0123": text, "U0123": None})
    home = HomeChannel(platform=Platform.SLACK, chat_id="U0123", name="VooDoo DM")
    runner = _FakeRunner([(Platform.SLACK, home, _FakeTransport(adapter))])

    report = await send_tier0_alert(runner, ledger, incident)

    assert report.voodoo_confirmed is True
    assert adapter.read_back_calls == ["D0123"]  # queried the resolved channel, not "U0123"


@pytest.mark.asyncio
async def test_a_bonus_telegram_channel_never_gates_voodoo_confirmation(tmp_path, monkeypatch):
    """VooDoo's own stated preference: Slack is primary, a Telegram-only
    hiccup on the bonus channel is not itself escalation-worthy."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    slack_adapter = _FakeAdapter(read_back_text=text)
    telegram_adapter = _FakeAdapter(send_raises=True)  # the bonus channel fails entirely
    telegram_home = HomeChannel(platform=Platform.TELEGRAM, chat_id="T-chat", name="backup")
    runner = _FakeRunner([
        _slack_channel(slack_adapter),
        (Platform.TELEGRAM, telegram_home, _FakeTransport(telegram_adapter)),
    ])

    report = await send_tier0_alert(runner, ledger, incident)  # must not raise

    assert report.voodoo_confirmed is True  # Slack alone still confirms
    assert len(runner.bonus_sends) == 1  # the Telegram bonus send was attempted


# ── send_tier0_alert: team + ULTRON copy (real kanban task) ──

@pytest.mark.asyncio
async def test_team_and_ultron_confirmed_via_a_real_kanban_task(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text)
    runner = _FakeRunner([_slack_channel(adapter)])

    report = await send_tier0_alert(runner, ledger, incident)

    assert report.team_confirmed is True
    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute(
            "SELECT status, body FROM tasks WHERE idempotency_key = ?",
            (f"medic-tier0-{incident.incident_id}",),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    assert row["status"] == "triage"  # triage=True -> real status, not a separate boolean column
    assert row["body"] == text
    for recipient in ("team", "ULTRON"):
        delivery = next(d for d in ledger.delivery_attempts(incident.incident_id) if d.recipient == recipient)
        assert delivery.status == "confirmed"


@pytest.mark.asyncio
async def test_re_sending_tier0_for_the_same_incident_reuses_the_same_kanban_task(tmp_path, monkeypatch):
    """A housekeeping tick re-observing the same still-open incident (e.g. a
    MEDIC restart, or the ledger re-confirming it) must not spam a fresh
    kanban notice every time."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text)
    runner = _FakeRunner([_slack_channel(adapter)])

    first = await send_tier0_alert(runner, ledger, incident)
    second = await send_tier0_alert(runner, ledger, incident)
    assert first.team_confirmed is True
    assert second.team_confirmed is True

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        count = conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE idempotency_key = ?", (f"medic-tier0-{incident.incident_id}",),
        ).fetchone()[0]
    finally:
        conn.close()
    assert count == 1


@pytest.mark.asyncio
async def test_send_tier0_alert_never_raises_even_if_the_kanban_write_fails(tmp_path, monkeypatch):
    """connect_closing()/create_task() auto-initialize a missing kanban DB (verified directly:
    hermes_cli/kanban_db_connect.py's own connect() docstring, "Open (and initialize if needed)"),
    so a merely-nonexistent path is not a real failure mode -- simulate a genuine write failure
    instead, and confirm VooDoo's own copy is entirely unaffected by it (never a relay chain)."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()

    def _boom(*a, **k):
        raise RuntimeError("kanban write failed")
    monkeypatch.setattr(kb, "create_task", _boom)

    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text)
    runner = _FakeRunner([_slack_channel(adapter)])

    report = await send_tier0_alert(runner, ledger, incident)  # must not raise

    assert report.voodoo_confirmed is True  # VooDoo's own copy is independent of the kanban DB
    assert report.team_confirmed is False
    assert report.team_error == "kanban_error"


@pytest.mark.asyncio
async def test_send_tier0_alert_survives_home_channel_discovery_raising_mid_iteration(tmp_path, monkeypatch):
    """Found by independent review: _home_channel_transports() is a GENERATOR
    that can itself raise while producing its next item (e.g. from
    resolve_delivery_transport() querying a Relay adapter) -- that raise
    happens at the `for` statement itself, escaping any try/except placed
    only around the loop BODY. Must not crash the whole Tier 0 alert; the
    team/ULTRON dispatch below must still run."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    ledger, incident = _incident(tmp_path)

    class _ExplodingRunner(_FakeRunner):
        def _home_channel_transports(self):
            raise RuntimeError("resolve_delivery_transport blew up mid-iteration")

    report = await send_tier0_alert(_ExplodingRunner([]), ledger, incident)  # must not raise

    assert report.voodoo_confirmed is False
    assert report.voodoo_error == "no_slack_home_channel_configured"
    assert report.team_confirmed is True  # team/ULTRON dispatch still ran


# ── send_tier0_alert: recording the incident thread for two-way interactivity ──

@pytest.mark.asyncio
async def test_records_the_incident_thread_on_a_successful_top_level_send(tmp_path, monkeypatch):
    """No pre-configured home.thread_id -- the alert itself posts top-level, so its OWN message
    id becomes the thread root a later human reply would carry as thread_ts."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    from agent.medic_interactivity import IncidentThreadStore

    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text, raw_response_channel="C1")
    runner = _FakeRunner([_slack_channel(adapter, scope_id="T1")])
    store = IncidentThreadStore(tmp_path / "incident-threads.jsonl")

    await send_tier0_alert(runner, ledger, incident, thread_store=store)

    thread = store.get(incident.incident_id)
    assert thread is not None
    assert thread.chat_id == "C1"
    assert thread.thread_id == "1000.001"  # the alert's own message id
    assert thread.scope_id == "T1"


@pytest.mark.asyncio
async def test_no_thread_recorded_when_the_home_channel_already_has_a_configured_thread(tmp_path, monkeypatch):
    """Found by independent review: a message posted INTO an already-configured home.thread_id
    (e.g. /sethome run from inside an existing Slack thread) shares that SAME thread across every
    future home-channel send, including every other incident's own Tier 0 alert -- recording it
    here would make two-way interactivity unable to tell which incident a reply is actually
    about, so this incident is deliberately left unrecorded (Tier 0 delivery itself is entirely
    unaffected -- see the next assertion)."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    from agent.medic_interactivity import IncidentThreadStore

    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text, raw_response_channel="C1")
    runner = _FakeRunner([_slack_channel(adapter, thread_id="50.00", scope_id="T1")])
    store = IncidentThreadStore(tmp_path / "incident-threads.jsonl")

    report = await send_tier0_alert(runner, ledger, incident, thread_store=store)

    assert report.voodoo_confirmed is True  # unaffected
    assert store.get(incident.incident_id) is None


@pytest.mark.asyncio
async def test_no_thread_recorded_when_the_slack_send_itself_fails(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()
    from agent.medic_interactivity import IncidentThreadStore

    ledger, incident = _incident(tmp_path)
    adapter = _FakeAdapter(send_succeeds=False)
    runner = _FakeRunner([_slack_channel(adapter)])
    store = IncidentThreadStore(tmp_path / "incident-threads.jsonl")

    await send_tier0_alert(runner, ledger, incident, thread_store=store)

    assert store.get(incident.incident_id) is None


@pytest.mark.asyncio
async def test_a_thread_store_failure_never_affects_the_tier0_delivery_outcome(tmp_path, monkeypatch):
    """Interactivity is strictly additive, best-effort -- a broken thread_store must never
    regress the load-bearing VooDoo alert send itself."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()

    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text, raw_response_channel="C1")
    runner = _FakeRunner([_slack_channel(adapter, scope_id="T1")])

    class _BoomStore:
        def record_thread(self, *a, **k):
            raise RuntimeError("store blew up")

    report = await send_tier0_alert(runner, ledger, incident, thread_store=_BoomStore())  # must not raise

    assert report.voodoo_confirmed is True


@pytest.mark.asyncio
async def test_no_thread_store_given_is_a_complete_no_op_for_interactivity(tmp_path, monkeypatch):
    """The default (thread_store=None) call path -- every pre-existing caller/test of this
    function -- must behave exactly as before this feature was added."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    kb.init_db()

    ledger, incident = _incident(tmp_path)
    text = tier0_alert_text(incident)
    adapter = _FakeAdapter(read_back_text=text, raw_response_channel="C1")
    runner = _FakeRunner([_slack_channel(adapter, scope_id="T1")])

    report = await send_tier0_alert(runner, ledger, incident)  # thread_store omitted, must not raise

    assert report.voodoo_confirmed is True


# ── send_tier0_alert: real, live is_active_worker lookup for mission_silence (t_b95821c1) ──

@pytest.mark.asyncio
async def test_send_tier0_alert_uses_the_blocked_attention_wording_for_a_real_blocked_task(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    kb.init_db()
    with connect_closing() as conn:
        conn.execute(
            "INSERT INTO tasks (id, title, body, status, assignee, current_run_id, created_at) "
            "VALUES ('t_stuck', 'x', 'x', 'blocked', 'tron', NULL, 0)"
        )
        conn.commit()

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe(
        "t_stuck",
        TriggerObservation(
            kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
            evidence_id="t_stuck:mission-silence", treatment_authority="report-only:no-process-action",
        ),
        observed_at=NOW,
    )
    adapter = _FakeAdapter(read_back_text=None, raw_response_channel="C1")
    # readback must match whatever text was actually sent -- capture it via the fake adapter's own send call.
    runner = _FakeRunner([_slack_channel(adapter, scope_id="T1")])

    await send_tier0_alert(runner, ledger, incident)

    sent_text = adapter.sent[0][1]
    assert "has gone silent on an active task" not in sent_text
    assert "not necessarily an active worker" in sent_text


@pytest.mark.asyncio
async def test_send_tier0_alert_uses_the_active_worker_wording_for_a_real_running_task_with_a_current_run(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    kb.init_db()
    with connect_closing() as conn:
        conn.execute(
            "INSERT INTO tasks (id, title, body, status, assignee, current_run_id, created_at) "
            "VALUES ('t_running', 'x', 'x', 'running', 'tron', 7, 0)"
        )
        conn.commit()

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe(
        "t_running",
        TriggerObservation(
            kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
            evidence_id="t_running:mission-silence", treatment_authority="report-only:no-process-action",
        ),
        observed_at=NOW,
    )
    adapter = _FakeAdapter(read_back_text=None, raw_response_channel="C1")
    runner = _FakeRunner([_slack_channel(adapter, scope_id="T1")])

    await send_tier0_alert(runner, ledger, incident)

    sent_text = adapter.sent[0][1]
    assert "has gone silent on an active task" in sent_text


@pytest.mark.asyncio
async def test_send_tier0_alert_never_raises_when_the_active_worker_lookup_itself_fails(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "does-not-exist-dir" / "no.db"))

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe(
        "t_unreachable",
        TriggerObservation(
            kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
            evidence_id="t_unreachable:mission-silence", treatment_authority="report-only:no-process-action",
        ),
        observed_at=NOW,
    )
    adapter = _FakeAdapter(read_back_text=None, raw_response_channel="C1")
    runner = _FakeRunner([_slack_channel(adapter, scope_id="T1")])

    report = await send_tier0_alert(runner, ledger, incident)  # must not raise

    sent_text = adapter.sent[0][1]
    assert "has gone silent on an active task" not in sent_text  # falls back to the safe wording
