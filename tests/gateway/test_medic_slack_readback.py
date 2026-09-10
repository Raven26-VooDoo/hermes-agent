"""SlackAdapter.medic_read_back -- proof-of-delivery for MEDIC's Tier 0 alert (ECO-2026-000074
rebuild, 2026-09-10).

Returns the message's REAL posted text (not a bare boolean) so the caller
(agent.medic_notify / IncidentLedger.record_delivery) can hash-compare it against what was meant
to be sent -- Decision 7's own "exact hash read-back" discipline.
"""
from __future__ import annotations

import pytest

from plugins.platforms.slack.adapter import SlackAdapter


class _Client:
    def __init__(self, message):
        self.message = message
        self.calls = []

    async def conversations_history(self, **kwargs):
        self.calls.append(("history", kwargs))
        return {"messages": [self.message]}

    async def conversations_replies(self, **kwargs):
        self.calls.append(("replies", kwargs))
        return {"messages": [self.message]}


@pytest.mark.asyncio
async def test_medic_read_back_returns_the_real_posted_text_on_an_exact_match():
    adapter = object.__new__(SlackAdapter)
    client = _Client({"ts": "123.45", "text": "MEDIC: top1 lost its heartbeat."})
    adapter._get_client = lambda *_args, **_kwargs: client
    result = await adapter.medic_read_back(chat_id="C1", message_id="123.45", team_id="T1")
    assert result == "MEDIC: top1 lost its heartbeat."


@pytest.mark.asyncio
async def test_medic_read_back_none_when_the_ts_does_not_match():
    """The actual identity check -- a message existing in the channel at all
    is not proof THIS message was delivered."""
    adapter = object.__new__(SlackAdapter)
    client = _Client({"ts": "123.45", "text": "some other message"})
    adapter._get_client = lambda *_args, **_kwargs: client
    assert await adapter.medic_read_back(chat_id="C1", message_id="other-ts", team_id="T1") is None


@pytest.mark.asyncio
async def test_medic_thread_read_back_uses_the_provider_thread_endpoint():
    adapter = object.__new__(SlackAdapter)
    client = _Client({"ts": "123.45", "text": "threaded alert"})
    adapter._get_client = lambda *_args, **_kwargs: client
    result = await adapter.medic_read_back(chat_id="C1", message_id="123.45", thread_id="100.00", team_id="T1")
    assert result == "threaded alert"
    assert client.calls == [
        ("replies", {"channel": "C1", "oldest": "123.45", "latest": "123.45",
                      "inclusive": True, "ts": "100.00", "limit": 100}),
    ]


@pytest.mark.asyncio
async def test_medic_read_back_none_on_missing_required_identifiers():
    adapter = object.__new__(SlackAdapter)
    adapter._get_client = lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("must not be called"))
    assert await adapter.medic_read_back(chat_id="", message_id="123.45", team_id="T1") is None
    assert await adapter.medic_read_back(chat_id="C1", message_id="", team_id="T1") is None


@pytest.mark.asyncio
async def test_medic_read_back_works_without_a_team_id():
    """Found by independent review: team_id was originally REQUIRED, but a
    real, env-configured HomeChannel's scope_id is None unless the home was
    explicitly provisioned with team provenance -- the original hard
    requirement meant read-back failed closed on EVERY such install,
    permanently, even though _get_client itself already degrades gracefully
    with team_id=None (falls back to the channel-team cache, then the
    primary client) and the send itself works fine through that same path."""
    adapter = object.__new__(SlackAdapter)
    client = _Client({"ts": "123.45", "text": "MEDIC: top1 lost its heartbeat."})
    adapter._get_client = lambda *_args, **_kwargs: client
    result = await adapter.medic_read_back(chat_id="C1", message_id="123.45", team_id=None)
    assert result == "MEDIC: top1 lost its heartbeat."


@pytest.mark.asyncio
async def test_medic_read_back_fails_closed_on_a_provider_exception():
    adapter = object.__new__(SlackAdapter)

    class _BoomClient:
        async def conversations_history(self, **kwargs):
            raise RuntimeError("Slack API blew up")

    adapter._get_client = lambda *_args, **_kwargs: _BoomClient()
    assert await adapter.medic_read_back(chat_id="C1", message_id="123.45", team_id="T1") is None  # must not raise


@pytest.mark.asyncio
async def test_medic_thread_read_back_finds_the_reply_even_when_the_parent_is_returned_first():
    """Found by independent review: conversations.replies returns the thread's
    PARENT message first -- a limit:1 cap (as the first version of this
    method used) could return only the parent and never reach the actual
    target reply, permanently failing read-back for every threaded home
    channel."""
    adapter = object.__new__(SlackAdapter)

    class _MultiMessageClient:
        def __init__(self):
            self.calls = []

        async def conversations_replies(self, **kwargs):
            self.calls.append(kwargs)
            return {"messages": [
                {"ts": "100.00", "text": "thread parent -- returned first by Slack's real API"},
                {"ts": "123.45", "text": "the actual MEDIC alert reply"},
            ]}

    client = _MultiMessageClient()
    adapter._get_client = lambda *_args, **_kwargs: client
    result = await adapter.medic_read_back(chat_id="C1", message_id="123.45", thread_id="100.00", team_id="T1")
    assert result == "the actual MEDIC alert reply"
    assert client.calls[0]["limit"] > 1  # not capped to a single (parent-only) message


@pytest.mark.asyncio
async def test_medic_read_back_none_on_an_ambiguous_payload_shape():
    adapter = object.__new__(SlackAdapter)

    class _WeirdClient:
        async def conversations_history(self, **kwargs):
            return {"messages": "not-a-list"}

    adapter._get_client = lambda *_args, **_kwargs: _WeirdClient()
    assert await adapter.medic_read_back(chat_id="C1", message_id="123.45", team_id="T1") is None


# ── medic_list_thread_replies: MEDIC's two-way interactivity poller's own read primitive ──

class _RepliesClient:
    def __init__(self, messages):
        self.messages = messages
        self.calls = []

    async def conversations_replies(self, **kwargs):
        self.calls.append(kwargs)
        return {"messages": self.messages}


def _new_adapter(*, bot_user_id="UBOT", team_bot_user_ids=None):
    adapter = object.__new__(SlackAdapter)
    adapter._bot_user_id = bot_user_id
    adapter._team_bot_user_ids = team_bot_user_ids or {}
    return adapter


@pytest.mark.asyncio
async def test_lists_a_real_human_reply_excluding_the_thread_root():
    adapter = _new_adapter()
    client = _RepliesClient([
        {"ts": "100.00", "user": "UROOT", "text": "MEDIC — top1 has gone silent. MEDIC is responding."},
        {"ts": "101.00", "user": "UVOODOO", "text": "what's going on?"},
    ])
    adapter._get_client = lambda *_a, **_k: client
    replies = await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00", team_id="T1")
    assert replies == [{"ts": "101.00", "user": "UVOODOO", "text": "what's going on?"}]


@pytest.mark.asyncio
async def test_excludes_the_bots_own_replies():
    """MEDIC's own relayed answers must never be re-read back as a new human question --
    otherwise the poller would dispatch a worker to answer its own prior answer, forever."""
    adapter = _new_adapter(bot_user_id="UBOT")
    client = _RepliesClient([
        {"ts": "100.00", "user": "UROOT", "text": "root"},
        {"ts": "101.00", "user": "UVOODOO", "text": "question"},
        {"ts": "102.00", "user": "UBOT", "text": "MEDIC — answer for incident ..."},
    ])
    adapter._get_client = lambda *_a, **_k: client
    replies = await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00", team_id="T1")
    assert [r["ts"] for r in replies] == ["101.00"]


@pytest.mark.asyncio
async def test_excludes_replies_carrying_a_bot_id_even_without_a_matching_user_id():
    adapter = _new_adapter(bot_user_id="UBOT")
    client = _RepliesClient([
        {"ts": "100.00", "user": "UROOT", "text": "root"},
        {"ts": "101.00", "user": "UOTHERBOT", "bot_id": "B123", "text": "some other integration's message"},
    ])
    adapter._get_client = lambda *_a, **_k: client
    replies = await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00", team_id="T1")
    assert replies == []


@pytest.mark.asyncio
async def test_prefers_the_team_scoped_bot_user_id_over_the_global_default():
    adapter = _new_adapter(bot_user_id="UGLOBALBOT", team_bot_user_ids={"T1": "UTEAMBOT"})
    client = _RepliesClient([
        {"ts": "100.00", "user": "UROOT", "text": "root"},
        {"ts": "101.00", "user": "UTEAMBOT", "text": "team-scoped bot reply"},
    ])
    adapter._get_client = lambda *_a, **_k: client
    replies = await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00", team_id="T1")
    assert replies == []


@pytest.mark.asyncio
async def test_after_ts_strictly_excludes_the_boundary_reply_itself():
    """Slack's own `oldest` param is inclusive; the strict-after filter is what actually
    enforces exclusivity -- a reply already recorded as `last_seen_reply_ts` must never be
    re-surfaced as a brand new question on the next tick."""
    adapter = _new_adapter()
    client = _RepliesClient([
        {"ts": "100.00", "user": "UROOT", "text": "root"},
        {"ts": "101.00", "user": "UVOODOO", "text": "already seen"},
        {"ts": "102.00", "user": "UVOODOO", "text": "genuinely new"},
    ])
    adapter._get_client = lambda *_a, **_k: client
    replies = await adapter.medic_list_thread_replies(
        chat_id="C1", thread_id="100.00", after_ts="101.00", team_id="T1",
    )
    assert [r["ts"] for r in replies] == ["102.00"]
    assert client.calls[0]["oldest"] == "101.00"


@pytest.mark.asyncio
async def test_returns_multiple_new_replies_oldest_first():
    adapter = _new_adapter()
    client = _RepliesClient([
        {"ts": "100.00", "user": "UROOT", "text": "root"},
        {"ts": "101.00", "user": "UVOODOO", "text": "first"},
        {"ts": "102.00", "user": "UVOODOO", "text": "second"},
    ])
    adapter._get_client = lambda *_a, **_k: client
    replies = await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00", team_id="T1")
    assert [r["text"] for r in replies] == ["first", "second"]


@pytest.mark.asyncio
async def test_empty_list_on_missing_required_identifiers():
    adapter = _new_adapter()
    adapter._get_client = lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("must not be called"))
    assert await adapter.medic_list_thread_replies(chat_id="", thread_id="100.00") == []
    assert await adapter.medic_list_thread_replies(chat_id="C1", thread_id="") == []


@pytest.mark.asyncio
async def test_fails_closed_to_an_empty_list_on_a_provider_exception():
    adapter = _new_adapter()

    class _BoomClient:
        async def conversations_replies(self, **kwargs):
            raise RuntimeError("Slack API blew up")

    adapter._get_client = lambda *_a, **_k: _BoomClient()
    assert await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00") == []  # must not raise


@pytest.mark.asyncio
async def test_empty_list_on_an_ambiguous_payload_shape():
    adapter = _new_adapter()

    class _WeirdClient:
        async def conversations_replies(self, **kwargs):
            return {"messages": "not-a-list"}

    adapter._get_client = lambda *_a, **_k: _WeirdClient()
    assert await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00") == []


@pytest.mark.asyncio
async def test_warns_and_still_returns_data_when_the_single_page_cap_is_hit(caplog):
    """Found by independent review: no pagination exists here -- a thread with 200+ new messages
    between two polls would silently lose whatever fell off this single page. Not chased further
    (unreachable in practice under this poller's own 60s cadence + human-paced replies), but must
    at least be diagnosable, not silently accepted."""
    adapter = _new_adapter()
    messages = [{"ts": "100.00", "user": "UROOT", "text": "root"}]
    messages += [{"ts": f"1{i:03d}.00", "user": "UVOODOO", "text": f"msg {i}"} for i in range(200)]
    client = _RepliesClient(messages)
    adapter._get_client = lambda *_a, **_k: client
    import logging
    with caplog.at_level(logging.WARNING):
        replies = await adapter.medic_list_thread_replies(chat_id="C1", thread_id="100.00", team_id="T1")
    assert len(replies) == 200
    assert any("single-page cap" in record.message for record in caplog.records)
