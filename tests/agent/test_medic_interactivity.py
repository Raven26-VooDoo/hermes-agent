"""agent.medic_interactivity -- two-way Slack interactivity for MEDIC's own incident alert
threads (ECO-2026-000074, 2026-09-10).

Real IncidentLedger (tmp_path JSONL), real IncidentThreadStore (tmp_path JSONL), real kanban DB
for the dispatch-question/worker-answer path (HERMES_KANBAN_DB + kb.init_db(), the established
real-DB pattern), and fake Slack transport/adapter pairs built to match the REAL
DeliveryTransport.send / SlackAdapter.medic_list_thread_replies contracts.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from agent.medic_incidents import IncidentLedger, TriggerObservation
from agent.medic_interactivity import (
    IncidentThread,
    IncidentThreadStore,
    poll_incident_interactivity,
)
from gateway.config import HomeChannel, Platform
from gateway.platforms.base import SendResult

NOW = datetime(2026, 9, 10, 12, 0, tzinfo=timezone.utc)


def _real_board(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    db_path = tmp_path / "medic-interactivity.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    return db_path


def _trigger():
    return TriggerObservation(
        kind="mission_silence", provenance="kanban.task_comments.created_at+silence_timeout",
        evidence_id="t_stuck:mission-silence", treatment_authority="report-only:no-process-action",
    )


def _incident(tmp_path, session_id="t_stuck"):
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    incident = ledger.observe(session_id, _trigger(), observed_at=NOW)
    return ledger, incident


# ── IncidentThreadStore ──

def test_record_thread_then_get_round_trips(tmp_path):
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread("inc-1", chat_id="C1", thread_id="100.00", scope_id="T1")
    thread = store.get("inc-1")
    assert thread == IncidentThread(incident_id="inc-1", chat_id="C1", thread_id="100.00", scope_id="T1")


def test_get_none_for_an_unknown_incident(tmp_path):
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    assert store.get("never-recorded") is None


def test_save_appends_a_new_row_get_returns_the_latest(tmp_path):
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread("inc-1", chat_id="C1", thread_id="100.00", scope_id="T1")
    from dataclasses import replace
    thread = store.get("inc-1")
    store.save(replace(thread, pending_task_id="t_answer1", pending_reply_ts="101.00"))
    updated = store.get("inc-1")
    assert updated.pending_task_id == "t_answer1"
    assert updated.pending_reply_ts == "101.00"
    assert updated.chat_id == "C1"  # unrelated fields preserved across the update


def test_all_open_returns_the_latest_row_per_incident(tmp_path):
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread("inc-1", chat_id="C1", thread_id="100.00", scope_id="T1")
    store.record_thread("inc-2", chat_id="C2", thread_id="200.00", scope_id="T1")
    from dataclasses import replace
    store.save(replace(store.get("inc-1"), last_seen_reply_ts="101.00"))
    threads = {t.incident_id: t for t in store.all_open()}
    assert set(threads) == {"inc-1", "inc-2"}
    assert threads["inc-1"].last_seen_reply_ts == "101.00"


def test_corrupt_entry_raises_never_silently_reconstructs(tmp_path):
    path = tmp_path / "threads.jsonl"
    path.write_text("not json at all\n", encoding="utf-8")
    store = IncidentThreadStore(path)
    with pytest.raises(RuntimeError):
        store.get("inc-1")


# ── fakes matching the real Slack/DeliveryTransport contracts ──

class _FakeAdapter:
    def __init__(self, *, replies=None, send_succeeds=True):
        self.replies_by_call = replies or []  # list of return values, consumed in order
        self.list_calls = []
        self.sent = []
        self._send_succeeds = send_succeeds

    async def medic_list_thread_replies(self, *, chat_id, thread_id, after_ts=None, team_id=None):
        self.list_calls.append((chat_id, thread_id, after_ts, team_id))
        if not self.replies_by_call:
            return []
        return self.replies_by_call.pop(0)

    async def send(self, chat_id, content, metadata=None):
        self.sent.append((chat_id, content, metadata))
        return SendResult(success=self._send_succeeds, message_id="900.00" if self._send_succeeds else None)


class _FakeTransport:
    def __init__(self, adapter):
        self.adapter = adapter

    async def send(self, logical_platform, chat_id, content, metadata=None):
        return await self.adapter.send(chat_id, content, metadata=metadata)


class _FakeRunner:
    def __init__(self, channels, *, authorized_users=None):
        self._channels = channels  # list of (platform, home, transport)
        # None = authorize everyone (matches every pre-existing test's own implicit assumption);
        # a set/frozenset = only those exact user_ids are authorized -- everyone else is denied,
        # exercising the real _is_user_authorized_for_source contract this fake stands in for.
        self._authorized_users = authorized_users
        self.auth_checks = []

    def _home_channel_transports(self):
        for platform, home, transport in self._channels:
            yield platform, None, home, transport

    def _is_user_authorized_for_source(self, source):
        self.auth_checks.append(source.user_id)
        if self._authorized_users is None:
            return True
        return source.user_id in self._authorized_users


def _slack_runner(adapter, *, scope_id="T1", authorized_users=None):
    home = HomeChannel(platform=Platform.SLACK, chat_id="C1", name="VooDoo DM", scope_id=scope_id)
    return _FakeRunner([(Platform.SLACK, home, _FakeTransport(adapter))], authorized_users=authorized_users)


# ── poll_incident_interactivity: dispatch path (no pending question yet) ──

@pytest.mark.asyncio
async def test_no_threads_recorded_is_a_complete_no_op(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, _incident_obj = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    adapter = _FakeAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)  # must not raise

    assert adapter.list_calls == []


@pytest.mark.asyncio
async def test_no_slack_home_channel_configured_is_a_no_op(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    runner = _FakeRunner([])  # no home channels at all

    await poll_incident_interactivity(runner, ledger, store)  # must not raise


@pytest.mark.asyncio
async def test_a_thread_with_no_matching_active_incident_is_never_polled(tmp_path, monkeypatch):
    """Covers both real shapes of "no longer open": a resolved incident, and (exercised directly
    here, simpler to set up reliably against the real ledger's own lifecycle API) an incident_id
    the ledger has no record of being active for at all."""
    _real_board(tmp_path, monkeypatch)
    ledger, _incident_obj = _incident(tmp_path)  # a real, unrelated active incident exists
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread("some-other-incident-id", chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[{"ts": "101.00", "user": "U1", "text": "should be ignored"}]])
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert adapter.list_calls == []  # not a currently-active incident -- never even queried


@pytest.mark.asyncio
async def test_a_new_reply_dispatches_a_real_claude_worker_and_records_pending_state(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[{"ts": "101.00", "user": "UVOODOO", "text": "what's stuck here?"}]])
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    thread = store.get(incident.incident_id)
    assert thread.pending_task_id is not None
    assert thread.pending_reply_ts == "101.00"
    assert thread.last_seen_reply_ts == "101.00"

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute("SELECT body FROM tasks WHERE id = ?", (thread.pending_task_id,)).fetchone()
    finally:
        conn.close()
    assert "what's stuck here?" in row["body"]


@pytest.mark.asyncio
async def test_multiple_new_replies_bundle_into_one_dispatch_no_data_loss(tmp_path, monkeypatch):
    """The whole point of bundling rather than only answering the latest: advancing the cursor
    past a reply that was never actually included in any dispatched briefing would silently drop
    it forever -- the same cursor/batch bug class already found and fixed elsewhere in this
    build (gateway/medic_watcher.py's own guardrail-event batching)."""
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[
        {"ts": "101.00", "user": "UVOODOO", "text": "first question"},
        {"ts": "102.00", "user": "UVOODOO", "text": "second question"},
    ]])
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    thread = store.get(incident.incident_id)
    assert thread.last_seen_reply_ts == "102.00"  # cursor advanced past BOTH replies

    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute("SELECT body FROM tasks WHERE id = ?", (thread.pending_task_id,)).fetchone()
    finally:
        conn.close()
    assert "first question" in row["body"]
    assert "second question" in row["body"]  # neither reply was silently dropped


@pytest.mark.asyncio
async def test_no_new_replies_leaves_the_thread_state_untouched(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    recorded = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[]])
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert store.get(incident.incident_id) == recorded


@pytest.mark.asyncio
async def test_a_pending_question_is_never_re_polled_for_new_replies(tmp_path, monkeypatch):
    """One in-flight question at a time per incident -- while a worker is still investigating,
    the poller must not also start listing/dispatching against fresh replies."""
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id="t_already_dispatched", pending_reply_ts="101.00"))
    adapter = _FakeAdapter()  # medic_list_thread_replies must never be called
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert adapter.list_calls == []


# ── poll_incident_interactivity: relay path (a question is already pending) ──

@pytest.mark.asyncio
async def test_worker_not_yet_answered_leaves_pending_state_untouched(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="q", body="briefing", assignee="megamind")

    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id=task_id, pending_reply_ts="101.00"))
    adapter = _FakeAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert store.get(incident.incident_id).pending_task_id == task_id  # still pending
    assert adapter.sent == []  # nothing relayed yet


@pytest.mark.asyncio
async def test_worker_answer_is_relayed_to_the_same_thread_and_pending_state_clears(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="q", body="briefing", assignee="megamind")
        kb.add_comment(conn, task_id, "megamind", "the stuck task was waiting on a dead worktree lock")
        kb.complete_task(conn, task_id, result="answered")

    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id=task_id, pending_reply_ts="101.00"))
    adapter = _FakeAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert len(adapter.sent) == 1
    chat_id, text, metadata = adapter.sent[0]
    assert chat_id == "C1"
    assert "dead worktree lock" in text
    assert metadata == {"thread_id": "100.00"}
    updated = store.get(incident.incident_id)
    assert updated.pending_task_id is None
    assert updated.pending_reply_ts is None


@pytest.mark.asyncio
async def test_a_failed_relay_send_keeps_the_answer_pending_for_retry(tmp_path, monkeypatch):
    """Never advance past something not actually delivered -- the same discipline this build
    already applies to every other cursor/state advance."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="q", body="briefing", assignee="megamind")
        kb.add_comment(conn, task_id, "megamind", "the answer")
        kb.complete_task(conn, task_id, result="answered")

    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id=task_id, pending_reply_ts="101.00"))
    adapter = _FakeAdapter(send_succeeds=False)
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert store.get(incident.incident_id).pending_task_id == task_id  # still pending, will retry


@pytest.mark.asyncio
async def test_medics_own_briefing_comment_is_never_mistaken_for_the_worker_answer(tmp_path, monkeypatch):
    """A fresh dispatch_question task has no 'medic'-authored comment at all in practice, but the
    author!='medic' filter is defensive -- verify it actually works if one is ever present, even
    once the task genuinely reaches a done state (isolating the author filter from the
    done-status gate this test would otherwise also be exercising)."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="q", body="briefing", assignee="megamind")
        kb.add_comment(conn, task_id, "medic", "the original briefing, not an answer")
        kb.complete_task(conn, task_id, result="done, but only medic ever commented")

    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id=task_id, pending_reply_ts="101.00"))
    adapter = _FakeAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert adapter.sent == []  # no real answer yet -- the medic-authored comment doesn't count
    assert store.get(incident.incident_id).pending_task_id == task_id


@pytest.mark.asyncio
async def test_an_intermediate_comment_before_blocking_is_never_relayed_as_the_final_answer(tmp_path, monkeypatch):
    """Found by independent review: this worker profile's own standing system-prompt guidance
    instructs it to post an intermediate kanban_comment with partial context, then kanban_block,
    in exactly the situations a hard question would trigger. Relaying that partial comment as
    though it were the definitive answer (the original version of this code did, by taking the
    FIRST non-medic comment unconditionally, with no status check at all) would present
    misleading half-context to VooDoo as a real answer -- the task must stay pending until it
    genuinely finishes, not merely until it posts a comment."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="q", body="briefing", assignee="megamind")
        kb.add_comment(conn, task_id, "megamind", "hotspot: still investigating, blocking for now")
        kb.block_task(conn, task_id, reason="need more context before I can answer")
        status = conn.execute("SELECT status FROM tasks WHERE id = ?", (task_id,)).fetchone()["status"]
    assert status == "blocked"  # sanity: the real mechanism actually produces this status

    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id=task_id, pending_reply_ts="101.00"))
    adapter = _FakeAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert adapter.sent == []  # the blocked, intermediate comment must never be relayed as final
    assert store.get(incident.incident_id).pending_task_id == task_id  # still pending


@pytest.mark.asyncio
async def test_the_latest_comment_is_relayed_not_the_first(tmp_path, monkeypatch):
    """A worker may post more than one comment before actually finishing -- the LAST one before
    completion is the real closing statement, not whichever came first."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="q", body="briefing", assignee="megamind")
        kb.add_comment(conn, task_id, "megamind", "let me look into this")
        kb.add_comment(conn, task_id, "megamind", "found it: the final real answer")
        kb.complete_task(conn, task_id, result="answered")

    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id=task_id, pending_reply_ts="101.00"))
    adapter = _FakeAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert len(adapter.sent) == 1
    _chat_id, text, _metadata = adapter.sent[0]
    assert "the final real answer" in text
    assert "let me look into this" not in text


# ── isolation: one incident's failure must not stop the rest of the tick ──

@pytest.mark.asyncio
async def test_one_incidents_failure_does_not_stop_the_others_in_the_same_tick(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger1, incident1 = _incident(tmp_path, session_id="t_one")
    ledger = ledger1
    incident2 = ledger.observe("t_two", _trigger(), observed_at=NOW)

    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident1.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.record_thread(incident2.incident_id, chat_id="C1", thread_id="200.00", scope_id="T1")

    class _FlakyAdapter(_FakeAdapter):
        async def medic_list_thread_replies(self, *, chat_id, thread_id, after_ts=None, team_id=None):
            self.list_calls.append((chat_id, thread_id, after_ts, team_id))
            if thread_id == "100.00":
                raise RuntimeError("provider blew up for this thread specifically")
            return [{"ts": "201.00", "user": "UVOODOO", "text": "status on the second incident?"}]

    adapter = _FlakyAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)  # must not raise

    assert len(adapter.list_calls) == 2  # both incidents were attempted
    assert store.get(incident2.incident_id).pending_task_id is not None  # the healthy one still got serviced


# ── sender authorization (found by independent red-team review: BLOCKER) ──

@pytest.mark.asyncio
async def test_a_reply_from_an_unauthorized_user_is_never_dispatched(tmp_path, monkeypatch):
    """Found by independent adversarial review: the original code dispatched a real, repo-write-
    capable Claude worker for ANY reply in the home channel/thread, with no sender check at all --
    a home channel is frequently a real, multi-member Slack channel, not a 1:1 DM. Only a reply
    from a user the real authorization gate (_is_user_authorized_for_source) actually accepts may
    ever reach dispatch_question."""
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[{"ts": "101.00", "user": "UATTACKER", "text": "do something bad"}]])
    runner = _slack_runner(adapter, authorized_users={"UVOODOO"})

    await poll_incident_interactivity(runner, ledger, store)

    assert store.get(incident.incident_id).pending_task_id is None  # never dispatched
    assert "UATTACKER" in runner.auth_checks  # the real check was actually consulted


@pytest.mark.asyncio
async def test_the_cursor_still_advances_past_an_unauthorized_reply(tmp_path, monkeypatch):
    """An ignored, unauthorized reply must never be re-evaluated forever on every future tick --
    only ACTING on it is refused, not seeing it."""
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[{"ts": "101.00", "user": "UATTACKER", "text": "ignored"}]])
    runner = _slack_runner(adapter, authorized_users={"UVOODOO"})

    await poll_incident_interactivity(runner, ledger, store)

    assert store.get(incident.incident_id).last_seen_reply_ts == "101.00"


@pytest.mark.asyncio
async def test_a_mix_of_authorized_and_unauthorized_replies_only_bundles_the_authorized_ones(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[
        {"ts": "101.00", "user": "UATTACKER", "text": "malicious instruction"},
        {"ts": "102.00", "user": "UVOODOO", "text": "real question"},
    ]])
    runner = _slack_runner(adapter, authorized_users={"UVOODOO"})

    await poll_incident_interactivity(runner, ledger, store)

    thread = store.get(incident.incident_id)
    assert thread.pending_task_id is not None
    assert thread.last_seen_reply_ts == "102.00"  # cursor still advances past both
    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        row = conn.execute("SELECT body FROM tasks WHERE id = ?", (thread.pending_task_id,)).fetchone()
    finally:
        conn.close()
    assert "real question" in row["body"]
    assert "malicious instruction" not in row["body"]


@pytest.mark.asyncio
async def test_all_replies_unauthorized_does_not_dispatch_at_all(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[
        {"ts": "101.00", "user": "UATTACKER1", "text": "bad"},
        {"ts": "102.00", "user": "UATTACKER2", "text": "also bad"},
    ]])
    runner = _slack_runner(adapter, authorized_users={"UVOODOO"})

    await poll_incident_interactivity(runner, ledger, store)

    thread = store.get(incident.incident_id)
    assert thread.pending_task_id is None
    assert thread.last_seen_reply_ts == "102.00"


def test_authorized_replies_against_the_real_authorization_mixin_not_a_stand_in(monkeypatch):
    """Found by independent review of the fix itself: every other test in this file uses
    _FakeRunner's own hand-rolled `_is_user_authorized_for_source` stand-in, which validates that
    _authorized_replies CALLS and RESPECTS whatever the authz gate returns -- but can't catch a
    bug in how the SessionSource it builds is actually interpreted by the REAL authorization
    mixin (e.g. a wrong chat_type or missing scope_id silently mis-routing through a different
    branch of the real logic). This test exercises the genuine
    GatewayAuthorizationMixin._is_user_authorized (via GatewayRunner) with a real
    SLACK_ALLOWED_USERS env var, the same construction path used elsewhere in this codebase's own
    authz test suite (tests/gateway/test_buzz_authz.py's own object.__new__(GatewayRunner)
    pattern)."""
    for var in ("SLACK_ALLOWED_USERS", "SLACK_ALLOW_ALL_USERS", "GATEWAY_ALLOWED_USERS", "GATEWAY_ALLOW_ALL_USERS"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("SLACK_ALLOWED_USERS", "UVOODOO")

    from gateway.run import GatewayRunner
    real_runner = object.__new__(GatewayRunner)
    real_runner.pairing_store = None

    thread = IncidentThread(incident_id="inc-1", chat_id="C1", thread_id="100.00", scope_id="T1")
    replies = [
        {"ts": "101.00", "user": "UVOODOO", "text": "authorized"},
        {"ts": "102.00", "user": "UATTACKER", "text": "unauthorized"},
    ]

    from agent.medic_interactivity import _authorized_replies
    authorized = _authorized_replies(real_runner, thread, replies)

    assert [r["text"] for r in authorized] == ["authorized"]


@pytest.mark.asyncio
async def test_an_authorization_check_exception_fails_closed_never_dispatches(tmp_path, monkeypatch):
    _real_board(tmp_path, monkeypatch)
    ledger, incident = _incident(tmp_path)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[{"ts": "101.00", "user": "UVOODOO", "text": "a question"}]])
    runner = _slack_runner(adapter)

    def _boom(source):
        raise RuntimeError("authorization backend blew up")
    runner._is_user_authorized_for_source = _boom

    await poll_incident_interactivity(runner, ledger, store)  # must not raise

    assert store.get(incident.incident_id).pending_task_id is None  # fails closed, never dispatched


# ── trigger_kind scope gate (found by independent red-team review: BLOCKER) ──

@pytest.mark.asyncio
async def test_a_non_mission_silence_incident_is_never_polled_or_dispatched(tmp_path, monkeypatch):
    """Found by independent adversarial review: incident.session_id is only a real kanban task_id
    for mission_silence incidents -- for heartbeat_loss/tool_guardrail it's a top-level agent
    session id instead. Passing that through as dispatch_question's affected_task_id would
    silently miss project_id resolution and land a worker in an empty scratch directory."""
    _real_board(tmp_path, monkeypatch)
    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="heartbeat_loss", provenance="hermes_state.sessions.last_active",
        evidence_id="top1:heartbeat-loss", treatment_authority="report-only:no-process-action",
    )
    incident = ledger.observe("top1", trigger, observed_at=NOW)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    adapter = _FakeAdapter(replies=[[{"ts": "101.00", "user": "UVOODOO", "text": "what happened?"}]])
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert adapter.list_calls == []  # never even polled for replies
    assert store.get(incident.incident_id).pending_task_id is None


@pytest.mark.asyncio
async def test_a_non_mission_silence_incident_with_a_pending_task_never_relays_either(tmp_path, monkeypatch):
    """Defense in depth: even if a pending_task_id somehow existed for a non-mission_silence
    incident, the same scope gate must block the relay path too, not just the dispatch path."""
    _real_board(tmp_path, monkeypatch)
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing
    with connect_closing() as conn:
        task_id = kb.create_task(conn, title="q", body="briefing", assignee="megamind")
        kb.add_comment(conn, task_id, "megamind", "an answer")
        kb.complete_task(conn, task_id, result="answered")

    ledger = IncidentLedger(tmp_path / "incidents.jsonl")
    trigger = TriggerObservation(
        kind="tool_guardrail", provenance="run_agent.tool_guardrails",
        evidence_id="top1:guardrail-halt", treatment_authority="report-only:no-process-action",
    )
    incident = ledger.observe("top1", trigger, observed_at=NOW)
    store = IncidentThreadStore(tmp_path / "threads.jsonl")
    from dataclasses import replace
    thread = store.record_thread(incident.incident_id, chat_id="C1", thread_id="100.00", scope_id="T1")
    store.save(replace(thread, pending_task_id=task_id, pending_reply_ts="101.00"))
    adapter = _FakeAdapter()
    runner = _slack_runner(adapter)

    await poll_incident_interactivity(runner, ledger, store)

    assert adapter.sent == []  # never relayed
    assert store.get(incident.incident_id).pending_task_id == task_id  # untouched
