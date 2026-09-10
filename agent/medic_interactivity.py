"""MEDIC's two-way Slack interactivity (ECO-2026-000074, 2026-09-10) -- VooDoo's own direct
requirement: he must be able to ask MEDIC questions during an active incident and get a real
answer, not just receive a one-way report, and this must work independent of ULTRON's own
session/process state (the load-bearing case is exactly MEDIC responding to ULTRON himself).

**Deliberately NOT built on a separate multiplexed MEDIC persona/profile session.** The plan
doc's own original design called for one; verified directly against this install's real, live
``~/.hermes/config.yaml`` before building anything, though: it has no ``multiplex_profiles`` or
``profile_homes`` keys at all. Standing up full profile-multiplexed Slack routing live is a
materially larger, higher-blast-radius change than this feature needs -- it changes how the
gateway resolves EVERY inbound Slack message's target session/profile, not just MEDIC's own -- and
is not something to flip on as a silent side effect of one feature. Flagged here as a real, known
gap (Milestone 6/7's actual reactive-persona work, still not built), not silently worked around.

**What this actually builds instead:** reuses this build's own established, already-reviewed
dispatch mechanism (``agent.medic_escalation``'s Tier 3 path -- a real, fresh Claude-powered kanban
worker with real repo/diagnostic tool access) as the "real answer" source. A housekeeping-tick
poller -- never a live hook into the Slack adapter's own inbound message-handling path, matching
this whole build's poll-based watcher architecture (``check_mission_silence``,
``check_top_level_heartbeats``) so this can never destabilize normal chat routing -- watches each
open incident's own known alert thread for new human replies, bundles any found into one briefing,
dispatches a fresh worker to investigate and answer, then relays the worker's own answer (once
posted as a kanban comment) back to the same Slack thread. This is a real answer from a real agent
with real tool access, genuinely independent of ULTRON's own session or process state (a fresh
kanban worker has no relationship to ULTRON's session at all) -- an honest, scoped substitute for
the not-yet-built reactive persona, not a silent redefinition of the requirement.

Same durability discipline as ``agent.medic_tier_progress.TierProgressStore``: append-only JSONL,
``fcntl`` advisory locking, reconstructed from scratch on every read.
"""
from __future__ import annotations

import logging
from contextlib import contextmanager
from dataclasses import dataclass, replace
import fcntl
import json
import os
from pathlib import Path
import threading
from typing import Any, Iterator, Optional

from hermes_constants import get_hermes_home

logger = logging.getLogger(__name__)

_process_lock = threading.Lock()


@dataclass(frozen=True)
class IncidentThread:
    incident_id: str
    chat_id: str
    thread_id: str
    scope_id: Optional[str] = None
    last_seen_reply_ts: Optional[str] = None
    pending_task_id: Optional[str] = None
    pending_reply_ts: Optional[str] = None


class IncidentThreadStore:
    """Append-only JSONL, one row per state change, reconstructed on every read -- same
    crash-safety discipline as ``IncidentLedger``/``TierProgressStore``, deliberately a separate
    file/store from both (a distinct concern: which real chat/thread a human would reply to for a
    given incident, not the notification lifecycle or the tier ladder)."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.lock_path = self.path.with_suffix(self.path.suffix + ".lock")

    @contextmanager
    def _locked(self) -> Iterator[None]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with _process_lock:
            with open(self.lock_path, "a+b") as lock_handle:
                fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)

    def _append(self, entry: dict) -> None:
        line = json.dumps(entry, sort_keys=True, separators=(",", ":")) + "\n"
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def _entries(self) -> list[dict]:
        if not self.path.exists():
            return []
        entries = []
        with open(self.path, "rb") as handle:
            for line_number, raw in enumerate(handle, start=1):
                try:
                    value = json.loads(raw.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    raise RuntimeError(
                        f"incident thread store corrupt: {self.path}: line {line_number}: {exc}"
                    ) from exc
                if not isinstance(value, dict):
                    raise RuntimeError(
                        f"incident thread store corrupt: {self.path}: line {line_number}: "
                        "entry is not a JSON object"
                    )
                entries.append(value)
        return entries

    @staticmethod
    def _from_entry(incident_id: str, entry: dict) -> IncidentThread:
        return IncidentThread(
            incident_id=incident_id, chat_id=entry["chat_id"], thread_id=entry["thread_id"],
            scope_id=entry.get("scope_id"), last_seen_reply_ts=entry.get("last_seen_reply_ts"),
            pending_task_id=entry.get("pending_task_id"), pending_reply_ts=entry.get("pending_reply_ts"),
        )

    def get(self, incident_id: str) -> Optional[IncidentThread]:
        """``None`` when no thread has ever been recorded for this incident -- a genuinely
        unanswerable state (Tier 0 either hasn't fired yet or its Slack send never succeeded),
        never guessed at."""
        with self._locked():
            latest: Optional[dict] = None
            for entry in self._entries():
                if entry.get("incident_id") == incident_id:
                    latest = entry
        return None if latest is None else self._from_entry(incident_id, latest)

    def all_open(self) -> list[IncidentThread]:
        """The latest recorded row per incident_id this store has ever seen. Filtering to
        incidents that are STILL open (per the ledger) is the caller's job -- this store has no
        ledger dependency of its own, matching every other MEDIC store's own single-concern
        discipline."""
        with self._locked():
            latest_by_id: dict[str, dict] = {}
            for entry in self._entries():
                latest_by_id[entry["incident_id"]] = entry
        return [self._from_entry(iid, entry) for iid, entry in latest_by_id.items()]

    def save(self, thread: IncidentThread) -> None:
        with self._locked():
            self._append({
                "incident_id": thread.incident_id, "chat_id": thread.chat_id,
                "thread_id": thread.thread_id, "scope_id": thread.scope_id,
                "last_seen_reply_ts": thread.last_seen_reply_ts,
                "pending_task_id": thread.pending_task_id, "pending_reply_ts": thread.pending_reply_ts,
            })

    def record_thread(self, incident_id: str, *, chat_id: str, thread_id: str, scope_id: Optional[str]) -> IncidentThread:
        """Called once, right after Tier 0's own real Slack send confirms which chat/thread it
        landed in (``agent.medic_notify.send_tier0_alert``). Tier 0 is itself idempotent
        per-incident, so a second call for the same incident_id should never legitimately happen
        -- but rather than raise and risk taking down the whole housekeeping tick over it, this
        just overwrites with the newer values, same fail-safe discipline as the rest of this
        module."""
        thread = IncidentThread(incident_id=incident_id, chat_id=chat_id, thread_id=thread_id, scope_id=scope_id)
        self.save(thread)
        return thread


def default_incident_thread_store() -> IncidentThreadStore:
    return IncidentThreadStore(get_hermes_home() / "medic" / "incident-threads.jsonl")


def _slack_home_transport(runner: Any) -> Optional[tuple[Any, Any]]:
    """The configured Slack home-channel ``(home, transport)`` pair, or ``None``. The WHOLE
    iteration is guarded, not just the loop body -- matching a lesson already paid for in
    ``agent.medic_notify.send_tier0_alert``: ``_home_channel_transports()`` is a generator that
    calls ``resolve_delivery_transport()`` per platform, which can itself raise mid-iteration."""
    from gateway.config import Platform
    try:
        for platform, _cfg, home, transport in runner._home_channel_transports():
            if platform == Platform.SLACK:
                return home, transport
    except Exception:
        logger.exception("medic_interactivity: Slack home-channel discovery failed")
    return None


#  A dispatched question worker stops ACTIVELY working in one of these states -- reaching either
# is treated as "done investigating," not just "posted a comment." Deliberately excludes
# "blocked": found by independent review, this worker profile's own standing system-prompt
# guidance (agent/prompt_builder.py's KANBAN_GUIDANCE) explicitly instructs it to post an
# INTERMEDIATE kanban_comment with partial context, then kanban_block, in exactly the situations
# a hard question would trigger -- relaying that partial comment as though it were the final
# answer (the original version of this function did, by taking the FIRST non-medic comment
# unconditionally) would present a partial, possibly misleading status as a definitive answer. A
# blocked question task is left pending indefinitely instead -- the same "no automatic resolution
# without a human decision" treatment `gateway/run.py`'s own ladder-relevance check already gives
# a `blocked` mission_silence task, for the same underlying reason (no active worker, only a
# human unblock/archive decision can move it forward).
_WORKER_DONE_STATUSES = frozenset({"done", "review"})


def _fetch_worker_answer(task_id: str, *, board: Optional[str]) -> Optional[str]:
    """The dispatched question worker's own LATEST comment (not the first -- see
    ``_WORKER_DONE_STATUSES``'s own comment for why), but ONLY once the task has actually stopped
    being actively worked. ``None`` -- not yet answered, still running, blocked, or the task/board
    is unreachable -- is a normal, expected result every tick until the worker genuinely finishes,
    never an error by itself. The ``author != 'medic'`` filter on the comment itself is defensive
    (a freshly ``create_task``'d question -- see ``agent.medic_escalation.dispatch_question`` --
    never actually gets a 'medic'-authored comment; only the REASSIGN branch of ``_dispatch``
    does that), matching this module's own belt-and-suspenders discipline elsewhere."""
    from hermes_cli.kanban_db_connect import connect_closing

    try:
        with connect_closing(board=board) as conn:
            task_row = conn.execute("SELECT status FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if task_row is None or task_row["status"] not in _WORKER_DONE_STATUSES:
                return None
            row = conn.execute(
                "SELECT body FROM task_comments WHERE task_id = ? AND author != 'medic' "
                "ORDER BY created_at DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            return row["body"] if row else None
    except Exception:
        logger.exception("medic_interactivity: reading worker answer failed for task %s", task_id)
        return None


async def _relay_answer(transport: Any, thread: IncidentThread, answer: str) -> bool:
    """Posts the worker's answer back into the same Slack thread VooDoo asked in. Returns whether
    the send itself reported success -- the caller only clears the pending-question state on a
    confirmed relay, so a failed relay is retried on the next tick rather than silently losing the
    answer (the exact same "never advance past something not actually delivered" discipline this
    whole build already applies everywhere else, e.g. ``gateway/medic_watcher.py``'s own cursor
    handling)."""
    from gateway.config import Platform

    text = f"MEDIC — answer for incident {thread.incident_id}:\n{answer}"
    try:
        result = await transport.send(
            Platform.SLACK, thread.chat_id, text, metadata={"thread_id": thread.thread_id},
        )
    except Exception:
        logger.exception("medic_interactivity: relay of worker answer failed for incident %s", thread.incident_id)
        return False
    return bool(getattr(result, "success", False))


def _authorized_replies(runner: Any, thread: IncidentThread, replies: list) -> list:
    """Filters ``replies`` down to only those from a Slack user this install's own real
    authorization gate (``GatewayRunner._is_user_authorized_for_source`` -- the SAME check every
    other inbound message on this live gateway already goes through: env allowlists like
    ``SLACK_ALLOWED_USERS``, pairing-store approvals, chat-scoped grants) would accept.

    Found by independent adversarial review: the original version dispatched a real, repo-write-
    capable Claude worker for ANY reply in the configured home channel/thread, with no sender
    check at all -- and a home channel is frequently a real, multi-member Slack CHANNEL, not a 1:1
    DM (confirmed directly on this install: its configured ``SLACK_HOME_CHANNEL`` is a channel id,
    not a DM). That was a genuine, unauthenticated privilege-escalation path: anyone able to post
    in that channel could get a real, attributed-to-VooDoo Claude agent with repo-write tooling to
    act on their behalf. Fails closed on any error -- a reply is only ever treated as authorized on
    an explicit ``True`` from the real authorization check, never assumed."""
    from gateway.config import Platform
    from gateway.session import SessionSource

    authorized = []
    for reply in replies:
        try:
            # chat_type is hardcoded to "group" -- correct for this install's actual home channel
            # (a real multi-member Slack channel, not a DM: verified against the real
            # SLACK_HOME_CHANNEL env value) and for any other channel-shaped home. Stated,
            # non-blocking limitation found by independent review: a home channel configured as a
            # DM would misclassify here and skip DM-specific authorization branches in
            # gateway/authz_mixin.py -- this module has no way to know the real chat_type from an
            # IncidentThread alone. Real per-thread chat_type wiring is separable future work if
            # this module is ever reused against a DM-shaped home channel.
            source = SessionSource(
                platform=Platform.SLACK, chat_id=thread.chat_id, chat_type="group",
                user_id=(reply.get("user") or None), scope_id=thread.scope_id,
            )
            if runner._is_user_authorized_for_source(source):
                authorized.append(reply)
            else:
                logger.warning(
                    "medic_interactivity: ignoring reply from an unauthorized Slack user on "
                    "incident %s's alert thread", thread.incident_id,
                )
        except Exception:
            logger.exception(
                "medic_interactivity: authorization check failed for a reply on incident %s -- "
                "treating as unauthorized (fail closed)", thread.incident_id,
            )
    return authorized


async def _service_one_incident_thread(
    runner: Any, transport: Any, incident: Any, thread_store: IncidentThreadStore, thread: IncidentThread, *,
    board: Optional[str],
) -> None:
    # Found by independent adversarial review: incident.session_id is only a real kanban task_id
    # for mission_silence incidents -- for heartbeat_loss/tool_guardrail (both live, currently-
    # producible trigger kinds), it's a top-level AGENT SESSION id instead. Passing that through
    # as dispatch_question's affected_task_id would silently miss the project_id lookup and land a
    # worker in an empty scratch directory, relaying a garbage/empty "answer" as if authoritative.
    # The ladder (agent/medic_ladder.py, via gateway/run.py's _medic_incident_relevance_check)
    # already restricts automated escalation to mission_silence alone for exactly this reason --
    # this mirrors the same, already-established scope narrowing rather than inventing a new one.
    if incident.trigger_kind != "mission_silence":
        return

    if thread.pending_task_id:
        answer = _fetch_worker_answer(thread.pending_task_id, board=board)
        if answer is None:
            return  # worker hasn't answered yet -- try again next tick
        if await _relay_answer(transport, thread, answer):
            thread_store.save(replace(thread, pending_task_id=None, pending_reply_ts=None))
        return  # one in-flight question at a time -- don't also poll for new replies this tick

    list_replies = getattr(transport.adapter, "medic_list_thread_replies", None)
    if not callable(list_replies):
        return
    raw_replies = await list_replies(
        chat_id=thread.chat_id, thread_id=thread.thread_id,
        after_ts=thread.last_seen_reply_ts, team_id=thread.scope_id,
    )
    if not raw_replies:
        return
    # The cursor still advances past EVERY raw reply seen (authorized or not) -- an unauthorized
    # reply must never be re-evaluated forever on every future tick just because it was ignored
    # rather than acted on.
    latest_ts = raw_replies[-1]["ts"]
    replies = _authorized_replies(runner, thread, raw_replies)
    if not replies:
        thread_store.save(replace(thread, last_seen_reply_ts=latest_ts))
        return

    # Bundle EVERY new, authorized reply since the cursor into one briefing rather than only the
    # latest -- answering just the newest and still advancing the cursor past the others would
    # silently drop them, the same cursor/batch bug class this build has already found and fixed
    # more than once elsewhere (gateway/medic_watcher.py's own guardrail-event batching).
    question_text = (
        replies[0]["text"] if len(replies) == 1
        else "\n".join(f"- {item['text']}" for item in replies)
    )

    # Known, accepted, narrow residual race (found by independent review verifying
    # agent.medic_resolution's own pending-question defer fix): between the `dispatch_question`
    # call above and the `thread_store.save(...)` below that actually records `pending_task_id`,
    # this incident briefly LOOKS un-pending to any concurrent reader -- including
    # agent.medic_resolution's own resolution check, which runs on a different thread and could
    # read `thread_store.get()` in exactly this window. If independent kanban recovery evidence
    # also exists for this same incident at that exact moment, resolution could resolve it right
    # here, before this save ever lands -- reintroducing the orphaned-answer failure mode in a
    # coincidence-dependent sliver too narrow to be worth a cross-module lock for. Not chased
    # further; a real, stated, low-probability gap, not silently unacknowledged.
    from agent.medic_escalation import dispatch_question

    result = dispatch_question(
        incident_id=thread.incident_id, affected_task_id=incident.session_id,
        question=question_text, reply_ts=latest_ts, board=board,
    )
    thread_store.save(replace(
        thread, pending_task_id=result.task_id, pending_reply_ts=latest_ts, last_seen_reply_ts=latest_ts,
    ))


async def poll_incident_interactivity(
    runner: Any, ledger: Any, thread_store: IncidentThreadStore, *, board: Optional[str] = None,
) -> None:
    """One housekeeping-tick pass over every incident with a known alert thread: relay a finished
    answer for any incident with a pending dispatched question, else poll for new human replies
    and dispatch a fresh Claude worker to answer any found. Never raises -- each incident's own
    failure is isolated and logged (the same per-identity guard discipline
    ``gateway/medic_watcher.py``'s own Phase 3 already established), so one bad thread/task never
    stops the rest of this tick's incidents from being served."""
    threads = thread_store.all_open()
    if not threads:
        return
    home_transport = _slack_home_transport(runner)
    if home_transport is None:
        return
    _home, transport = home_transport

    # A dict, not just a set of ids -- IncidentLedger.get() RAISES KeyError for an unknown id
    # rather than returning None, so the active-incident set doubles as the actual lookup source
    # here rather than re-querying the ledger per thread (and risking that raise).
    active_by_id = {incident.incident_id: incident for incident in ledger.active()}
    for thread in threads:
        incident = active_by_id.get(thread.incident_id)
        if incident is None:
            continue  # incident already resolved (or never existed) -- stop polling/relaying for it
        try:
            await _service_one_incident_thread(runner, transport, incident, thread_store, thread, board=board)
        except Exception:
            logger.exception("medic_interactivity: servicing incident thread failed for %s", thread.incident_id)
