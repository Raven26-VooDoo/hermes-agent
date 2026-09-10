"""MEDIC's Tier 0 immediate alert -- Decision 7's two-stage notification, stage one
(ECO-2026-000074 rebuild, 2026-09-10).

Fires the instant MEDIC engages, before treatment completes (Decision 7's own timing rule) --
deliberately minimal, never predictive (which tier ends up actually resolving the incident isn't
known yet at this point; guessing would violate the same never-assumed discipline that governs
every other MEDIC claim). Sent from gateway/watcher code, NOT from inside MEDIC's own sandboxed
persona: keeps the persona's own sandbox narrow (the design's own "known risk" resolution) and
makes this send strictly more available -- it doesn't depend on the persona session existing at
all, only on the gateway's own already-live adapters.

Two independent, parallel deliveries, matching ``agent.medic_incidents.MANDATORY_RECIPIENTS``
exactly:
  - **"VooDoo Slack"** -- a real Slack send to VooDoo's configured home channel, verified via
    Slack's own ``medic_read_back`` (an exact-text comparison against the actual posted message,
    not a bare send receipt). This is the load-bearing send: it must never depend on ULTRON's own
    state or availability, which is why it goes directly through the gateway's own live adapters
    rather than through any relay involving ULTRON's session. Any OTHER configured home channel
    (e.g. a Telegram backup) gets a best-effort bonus send that never gates confirmation --
    VooDoo's own stated preference: Slack is primary, a Telegram-only hiccup is not itself an
    escalation-worthy failure.
  - **"team" and "ULTRON"** -- a single real, durable kanban task (unassigned, ``triage=True``:
    this is a notice for a human/director to route, not pre-assigned work), created via the exact
    same ``create_task``/idempotency mechanism ``agent.medic_escalation`` already uses for Tiers
    2/3. Its own persisted ``body``, read back from the same connection immediately after insert,
    is the real "provider confirms this exact content landed" proof -- the kanban DB is a
    provider this module fully controls, so reading its own write back is exactly as real a
    confirmation as Slack's independent read-back, just against a different provider.

    **Explicit, stated assumption, not silently guessed:** routing "team"/"ULTRON" through an
    unassigned kanban notice, rather than a dedicated Slack channel or a specific director
    assignment, since no existing convention for either was found in this codebase (no "ultron"
    kanban-worker profile exists -- ULTRON is the root install itself, not a sub-profile worker).
    Flagged for review; easy to redirect to a different destination without touching the "VooDoo
    Slack" path at all.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from agent.medic_incidents import Incident, IncidentLedger

logger = logging.getLogger(__name__)

_TRIGGER_DESCRIPTIONS = {
    "heartbeat_loss": "lost its heartbeat",
    "tool_guardrail": "hit a tool-guardrail circuit breaker",
    "stale_child": "has a stale delegated child",
    "process_loss": "process appears to have died",
}

# mission_silence's own wording is NOT in the fixed dict above -- it depends on whether the task
# is a genuine active worker, resolved separately in tier0_alert_text (see its own docstring).
_MISSION_SILENCE_ACTIVE_WORKER_TEXT = "has gone silent on an active task"
_MISSION_SILENCE_BLOCKED_ATTENTION_TEXT = (
    "is blocked and has gone silent -- needs review, not necessarily an active worker"
)


def _trigger_description(trigger_kind: str) -> str:
    return _TRIGGER_DESCRIPTIONS.get(trigger_kind, f"triggered a {trigger_kind} signal")


def tier0_alert_text(incident: Incident, *, is_active_worker: Optional[bool] = None) -> str:
    """Deliberately minimal, never predictive -- the plan doc's own locked "Tier 0 alert
    content" rules: which agent, what triggered it, "MEDIC is responding." Full stop.

    ``is_active_worker`` only matters for ``mission_silence`` incidents -- found by independent
    review (t_b95821c1, an ULTRON design decision, live-traced by ORACLE against this install's
    own real board: t_254c44e8, t_6a3bfc75, t_9b70b742): real blocked/no-current-run tasks were
    uniformly described as "gone silent on an ACTIVE task," implying an unreachable active worker
    needing revival, when they were genuinely blocked awaiting a human decision -- not silently-
    stalled active execution. This does NOT stop blocked/stalled work from being surfaced at all
    (VooDoo's own original "surface aged blocked work" purpose is preserved, unchanged) -- only the
    framing changes. ``None`` (unknown/couldn't determine, e.g. the caller's own kanban lookup
    failed) deliberately gets the SAME safe, non-presumptive wording as ``False`` -- never defaults
    to the more alarming "active worker" framing when uncertain, matching this whole codebase's
    "can't prove it either way -> don't claim it" discipline.
    """
    if incident.trigger_kind == "mission_silence":
        description = _MISSION_SILENCE_ACTIVE_WORKER_TEXT if is_active_worker else _MISSION_SILENCE_BLOCKED_ATTENTION_TEXT
    else:
        description = _trigger_description(incident.trigger_kind)
    return (
        f"MEDIC — {incident.session_id} {description}. "
        f"MEDIC is responding. (incident {incident.incident_id})"
    )


@dataclass(frozen=True)
class Tier0Report:
    incident_id: str
    voodoo_confirmed: bool
    team_confirmed: bool
    voodoo_error: Optional[str] = None
    team_error: Optional[str] = None


async def _send_and_readback(
    transport: Any, home: Any, text: str,
) -> tuple[Optional[str], Optional[str], Optional[str], Optional[str]]:
    """Real Slack send, then real independent read-back verification.

    Returns ``(provider_message_id, resolved_chat_id, readback_text, error)`` -- deliberately NOT
    a bare bool. ``IncidentLedger.record_delivery`` owns the actual confirmed/failed decision (its
    own exact hash comparison between what was sent and what read back); this function's only job
    is to produce real evidence, never to decide "confirmed" itself. ``resolved_chat_id`` (the
    REAL channel Slack's own response confirms it posted to, not necessarily the one requested --
    see below) is returned alongside so a caller wiring up two-way interactivity
    (``agent.medic_interactivity``) can durably record exactly where a human reply would land,
    without re-deriving this same resolution logic a second time.

    Scoped limitation, stated plainly: does not construct Relay-specific metadata
    (``user_id``/``scope_id`` injection for a Relay-fronted transport) the way
    ``GatewayRunner._send_home_channel_message`` does -- correct for a native platform adapter
    (this install's actual configuration), not yet extended for a Relay-fronted one.
    """
    from gateway.config import Platform

    metadata = {"thread_id": home.thread_id} if home.thread_id else None
    try:
        result = await transport.send(Platform.SLACK, str(home.chat_id), text, metadata=metadata)
    except Exception:
        # A fixed, safe code, not the raw exception text -- IncidentLedger.record_delivery's own
        # error_code validation (_SAFE_LEDGER_VALUE) rejects most real exception messages outright
        # (quotes, @, newlines, etc.), which would raise INSIDE the ledger write itself. The real
        # exception is still fully logged above for operator diagnosis.
        logger.exception("medic_notify: Slack send failed for Tier 0 alert")
        return None, None, None, "send_exception"
    if not getattr(result, "success", False) or not getattr(result, "message_id", None):
        # A FIXED code, never the adapter's raw error string -- found by independent review: a
        # real SlackApiError's str() routinely contains parens/braces/quotes/newlines that
        # _SAFE_LEDGER_VALUE rejects, so record_delivery(error_code=...) below would itself raise
        # ValueError, uncaught, defeating this function's own "never raises" claim (and, since
        # that call happens before the team/ULTRON dispatch, silently skipping it too). The real
        # error is still fully logged here for operator diagnosis.
        logger.warning("medic_notify: Slack send failed for Tier 0 alert: %s", getattr(result, "error", None))
        return None, None, None, "send_failed"
    provider_message_id = str(result.message_id)
    # Read back using the channel Slack's OWN response confirms it posted to, not the channel we
    # originally asked for -- found by independent review: SlackAdapter.send() resolves a bare
    # user/DM id (e.g. "U0123") to its actual conversation id (e.g. "D0123") internally
    # (self._dm_target) before posting, and that resolved id is never returned to this caller
    # directly. Re-querying the ORIGINAL, unresolved home.chat_id against conversations.history
    # would silently fail for every DM home channel. raw_response is the real chat.postMessage
    # payload, which includes the actual "channel" the message landed in.
    raw_response = getattr(result, "raw_response", None)
    if not isinstance(raw_response, dict):
        # A real slack_sdk response (AsyncSlackResponse) is mapping-like but NOT a dict -- found
        # by a second independent review round: an isinstance(raw_response, dict) gate is always
        # False against the REAL production return path, silently making this fix a no-op (this
        # exact bug class already has a documented fix elsewhere in this codebase --
        # plugins/platforms/slack/adapter.py's own _slack_response_payload -- normalize the same
        # way here rather than re-introducing the mistake it was written to prevent).
        raw_response = getattr(raw_response, "data", None)
    resolved_chat_id = raw_response.get("channel") if isinstance(raw_response, dict) else None
    read_back_chat_id = str(resolved_chat_id) if resolved_chat_id else str(home.chat_id)
    read_back_fn = getattr(transport.adapter, "medic_read_back", None)
    if not callable(read_back_fn):
        return provider_message_id, read_back_chat_id, None, "adapter_has_no_read_back"
    try:
        readback_text = await read_back_fn(
            chat_id=read_back_chat_id, message_id=provider_message_id,
            thread_id=home.thread_id, team_id=home.scope_id,
        )
    except Exception:
        logger.exception("medic_notify: Slack read-back failed for Tier 0 alert")
        return provider_message_id, read_back_chat_id, None, "readback_exception"
    return provider_message_id, read_back_chat_id, readback_text, None


def _mission_silence_is_active_worker(incident: Incident, *, board: Optional[str]) -> Optional[bool]:
    """Fresh, live lookup at SEND time (not a value captured back at detection time) -- matches
    this whole build's "never trust stale data" discipline even more strictly than baking a
    snapshot into the ledger would: the task's real status could have changed in the moments
    between the watcher tick opening the incident and this async send actually running.

    Only meaningful for ``mission_silence`` (``incident.session_id`` is a real kanban task_id only
    for that trigger kind). Returns ``None`` -- never raises -- on any lookup failure, missing
    task, or a non-mission_silence incident; ``tier0_alert_text`` already treats ``None`` with the
    same safe, non-presumptive wording as ``False``, so a failed lookup here can never accidentally
    upgrade a report to the more alarming "active worker" framing.
    """
    if incident.trigger_kind != "mission_silence":
        return None
    try:
        from hermes_cli.kanban_db_connect import connect_closing
        with connect_closing(board=board) as conn:
            row = conn.execute(
                "SELECT status, current_run_id FROM tasks WHERE id = ?", (incident.session_id,),
            ).fetchone()
            if row is None:
                return None
            return row["status"] == "running" and row["current_run_id"] is not None
    except Exception:
        logger.exception(
            "medic_notify: could not determine active-worker status for incident %r; "
            "using the safe, non-presumptive Tier 0 wording", incident.incident_id,
        )
        return None


def _dispatch_team_notice(
    *, incident_id: str, title: str, body: str, board: Optional[str] = None,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Real, durable kanban notice for "team"/"ULTRON" visibility.

    Returns ``(task_id, readback_body, error)`` -- ``readback_body`` is the row's OWN persisted
    ``body`` column, read back from the same connection immediately after insert (or after an
    idempotent hit on retry), never just assumed to equal ``body`` because the insert didn't raise.
    """
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect_closing

    idempotency_key = f"medic-tier0-{incident_id}"
    try:
        with connect_closing(board=board) as conn:
            task_id = kb.create_task(
                conn, title=title, body=body, created_by="medic",
                idempotency_key=idempotency_key, triage=True, board=board,
            )
            row = conn.execute("SELECT body FROM tasks WHERE id = ?", (task_id,)).fetchone()
            if row is None:
                return task_id, None, "task_not_found_after_create"
            return task_id, row["body"], None
    except Exception:
        # Same fixed-safe-code discipline as _send_and_readback above -- see its comment.
        logger.exception("medic_notify: team/ULTRON Tier 0 notice failed for incident %r", incident_id)
        return None, None, "kanban_error"


async def send_tier0_alert(
    runner: Any, ledger: IncidentLedger, incident: Incident, *, board: Optional[str] = None,
    thread_store: Optional[Any] = None,
) -> Tier0Report:
    """Fire both mandatory-recipient deliveries for a newly-opened incident's Tier 0 alert.

    ``runner`` is duck-typed (only ``._home_channel_transports()`` and
    ``._send_home_channel_message(...)`` are used -- the exact same live methods every other
    gateway-initiated proactive notification in this codebase already goes through, e.g. the
    restart-complete/startup-online notices in ``gateway/run_notifications.py``). Never raises --
    a failure on either recipient is recorded honestly in the ledger and reflected in the returned
    report, not propagated to crash whatever housekeeping tick or caller invoked this.

    ``thread_store`` (an ``agent.medic_interactivity.IncidentThreadStore``, duck-typed here to
    avoid a hard import dependency for callers that don't need two-way interactivity, e.g. tests)
    is optional -- when given and the VooDoo Slack send genuinely succeeds, records which
    chat/thread it landed in so a later human reply on that exact thread can be found and
    answered. A missing/failing thread_store never affects Tier 0's own confirmed/failed outcome
    -- interactivity is a strictly additive, best-effort capability layered on top of the
    load-bearing alert send, never a precondition for it.
    """
    from gateway.config import Platform

    is_active_worker = _mission_silence_is_active_worker(incident, board=board)
    text = tier0_alert_text(incident, is_active_worker=is_active_worker)
    attempted_at = datetime.now(timezone.utc)

    slack_home = None
    try:
        # The whole iteration is guarded, not just the send inside it -- found by independent
        # review: _home_channel_transports() is a GENERATOR that calls resolve_delivery_transport()
        # per platform (which can itself raise, e.g. from a Relay adapter's fronts_platform()); a
        # raise mid-iteration happens at the `for` statement itself, outside any try/except placed
        # only around the loop body, and would previously have escaped this function entirely.
        for platform, _platform_cfg, home, transport in runner._home_channel_transports():
            if platform == Platform.SLACK:
                slack_home = (home, transport)
                continue
            # Bonus, best-effort fan-out (e.g. a Telegram backup channel) -- never gates the
            # "VooDoo Slack" mandatory recipient's confirmed/failed outcome.
            try:
                await runner._send_home_channel_message(
                    platform, home, transport, text, "MEDIC Tier 0 bonus-channel send failed for %s:%s: %s",
                )
            except Exception:
                logger.exception("medic_notify: bonus-channel Tier 0 send failed for %s", platform)
    except Exception:
        # Whatever channels were already discovered (including a real slack_home found before the
        # failure) are still used below -- a later channel's discovery failing must not erase
        # progress already made, nor prevent the team/ULTRON dispatch that follows.
        logger.exception("medic_notify: home-channel discovery failed mid-iteration for Tier 0 alert")

    if slack_home is None:
        provider_message_id, resolved_chat_id, readback_text, voodoo_error = (
            None, None, None, "no_slack_home_channel_configured",
        )
    else:
        home, transport = slack_home
        provider_message_id, resolved_chat_id, readback_text, voodoo_error = await _send_and_readback(
            transport, home, text,
        )
        if provider_message_id and resolved_chat_id and thread_store is not None and not home.thread_id:
            # Deliberately SKIPPED when home.thread_id is already configured (found by
            # independent review): /sethome run from inside an existing Slack thread persists
            # that thread_id so EVERY future home-channel send (restart notices, cron output, and
            # every MEDIC Tier 0 alert) lands in the SAME shared thread. Recording that shared
            # thread against this incident would make two-way interactivity unable to tell which
            # incident a human reply is actually about -- every concurrently-open incident
            # sharing that thread would see the same reply and each independently dispatch its
            # own worker against it. Only a top-level send (home.thread_id unset) makes the
            # alert's OWN message id a thread root unique to this one incident, which is the only
            # case two-way interactivity can safely attribute a reply to a single incident.
            try:
                thread_store.record_thread(
                    incident.incident_id, chat_id=resolved_chat_id, thread_id=provider_message_id,
                    scope_id=home.scope_id,
                )
            except Exception:
                # Best-effort, additive only -- see docstring. Never let this affect the Tier 0
                # delivery outcome computed below.
                logger.exception(
                    "medic_notify: recording incident thread for interactivity failed for %s",
                    incident.incident_id,
                )

    voodoo_delivery = ledger.record_delivery(
        incident.incident_id, recipient="VooDoo Slack", provider_message_id=provider_message_id,
        text=text, readback_text=readback_text, attempted_at=attempted_at, error_code=voodoo_error,
    )

    task_id, task_readback, team_error = _dispatch_team_notice(
        incident_id=incident.incident_id,
        title=f"MEDIC Tier 0 — {incident.session_id} ({incident.trigger_kind})",
        body=text, board=board,
    )
    team_delivery = ledger.record_delivery(
        incident.incident_id, recipient="team", provider_message_id=task_id,
        text=text, readback_text=task_readback, attempted_at=attempted_at, error_code=team_error,
    )
    ultron_delivery = ledger.record_delivery(
        incident.incident_id, recipient="ULTRON", provider_message_id=task_id,
        text=text, readback_text=task_readback, attempted_at=attempted_at, error_code=team_error,
    )

    return Tier0Report(
        incident_id=incident.incident_id,
        voodoo_confirmed=voodoo_delivery.status == "confirmed",
        team_confirmed=(team_delivery.status == "confirmed" and ultron_delivery.status == "confirmed"),
        voodoo_error=voodoo_error, team_error=team_error,
    )
