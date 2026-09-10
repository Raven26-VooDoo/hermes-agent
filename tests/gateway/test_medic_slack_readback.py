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
