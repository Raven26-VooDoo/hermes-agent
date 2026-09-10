"""MEDIC's cheap, deterministic, non-LLM watcher (ECO-2026-000074 rebuild, 2026-09-09).

Lives inside the gateway's existing housekeeping loop once wired (Milestone 2) — not new
infrastructure, not sandboxed, natural host-level read access, same failure isolation as every
other housekeeping chore. This module is added incrementally: Milestone 1 ships the pure,
independently-testable top-level heartbeat check only; it is not yet registered as a housekeeping
chore and not yet wired to the incident ledger or any notification path.

Heartbeat check needs no new writer. ``agent.activity_tracking.AIAgent._touch_activity`` already
persists ``sessions.last_activity_at`` (via ``SessionDB.touch_session_activity``, rate-limited to
at most once per ``SESSION_ACTIVITY_HEARTBEAT_MIN_INTERVAL_SECONDS`` = 60s) for *every* active
turn, top-level sessions included -- this is a pure read against that existing column, scoped to
the root install's own sessions (``parent_session_id IS NULL``, i.e. not a delegated child, which
already has its own stale-child detection via ``tools/delegate_tool_child_run.py``).
"""
from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping

logger = logging.getLogger(__name__)

from agent.medic_incidents import Incident, IncidentLedger, observations_from_snapshot
from agent.medic_pulse import PulseSnapshot, is_911
from agent.medic_signals import read_events_since

# No time limit is ever placed on legitimately heartbeating work (locked design, Decision 2) --
# this is purely "how long since the last confirmed sign of life," tuned against real production
# data per the design's own note that the exact threshold is a tuning parameter, not a fixed
# constant. 5 minutes is deliberately generous relative to the 60s write cadence: a genuinely
# healthy session, including one mid-way through a slow model call (which itself refreshes
# last_activity_ts per tools/delegate_tool_child_run.py's own heartbeat comment), should never
# come close to this gap.
DEFAULT_TOP_LEVEL_STALE_SECONDS = 300.0


@dataclass(frozen=True)
class TopLevelSessionPulse:
    session_id: str
    last_activity_at: float | None
    seconds_since_activity: float | None
    stale: bool


def check_top_level_heartbeats(
    session_db: Any, *, now: float | None = None, stale_after_seconds: float = DEFAULT_TOP_LEVEL_STALE_SECONDS,
) -> list[TopLevelSessionPulse]:
    """Pure read: every currently-open, actively-leased top-level session's staleness, worst-first.

    ``session_db`` is any object exposing a DB-API-ish ``execute`` (a real ``SessionDB``'s
    underlying connection, or a plain ``sqlite3.Connection`` in tests) against the standard
    ``sessions``/``session_turn_leases`` schema. A session with ``last_activity_at IS NULL``
    (started but never touched yet -- e.g. the very first moment of a brand-new session) is
    reported not-stale: it hasn't had a chance to prove liveness one way or the other, and a false
    911 on session start is exactly the failure mode Decision 2 exists to prevent.

    Only sessions holding a row (any row, expired or not) in ``session_turn_leases`` (the same
    durable, cross-process lease ``agent.turn_facade_lease.DurableTurnLease`` acquires at turn
    entry) are even considered here. Found live: ``sessions.last_activity_at`` only ever updates
    DURING an active turn (``agent.activity_tracking._touch_activity`` is called exclusively from
    turn/tool/API-call code paths, confirmed by reading every real call site) -- it freezes the
    moment a turn concludes and simply holds that value while a session sits correctly idle
    waiting for the next human message, for however long that takes. Without this lease gate,
    EVERY session would eventually look "stale" the instant nobody happens to be actively chatting
    with it, which is not a 911, it's a chat session between messages. A session with no lease row
    at all is reported not-stale here unconditionally, the same as "never touched yet": the row is
    only ever deleted on a CLEAN turn exit (``agent/turn_facade.py``'s own ``finally: lease.release()``),
    so no row means the last turn actually finished, not that something is silently wrong.

    Deliberately NOT filtered on ``expires_at > now`` (an earlier version of this fix was): a
    process that crashes mid-turn leaves its lease row behind, EXPIRED, forever -- per
    ``DurableTurnLease.stop_refresher``'s own docstring, that's the system's own signal for
    "stale-turn cleanup should reclaim this," not evidence nothing is wrong. Filtering those rows
    out made a crashed process permanently INVISIBLE to this check -- the single worst case,
    found by independent review. A lease row's mere presence (whether still valid or expired) means
    a turn was or is in flight; that's the only thing this gate needs to know. The 300s staleness
    threshold itself, not lease expiry, is what actually judges whether that turn is still healthy.
    """
    now = time.time() if now is None else now
    rows = session_db.execute(
        """
        SELECT s.id, s.last_activity_at FROM sessions s
        JOIN session_turn_leases l ON l.conversation_id = s.id
        WHERE s.parent_session_id IS NULL AND s.ended_at IS NULL
        """
    ).fetchall()
    pulses: list[TopLevelSessionPulse] = []
    for row in rows:
        session_id, last_activity_at = row[0], row[1]
        if last_activity_at is None:
            pulses.append(TopLevelSessionPulse(session_id, None, None, stale=False))
            continue
        try:
            seconds_since = now - float(last_activity_at)
        except (TypeError, ValueError):
            # A malformed value (SQLite's dynamic typing permits garbage in a REAL column) must
            # not poison every OTHER session's pulse in this sweep (found by independent review --
            # the original version had no per-row isolation at all). It also isn't reported stale:
            # a corrupt value is a data-integrity anomaly, not evidence of heartbeat loss, and
            # false-triggering a 911 for the wrong reason is exactly the failure mode Decision 2
            # exists to prevent. Same conservative "can't prove liveness either way" treatment as
            # a session that hasn't been touched yet.
            pulses.append(TopLevelSessionPulse(session_id, None, None, stale=False))
            continue
        pulses.append(TopLevelSessionPulse(
            session_id, float(last_activity_at), seconds_since,
            stale=seconds_since >= stale_after_seconds,
        ))
    pulses.sort(key=lambda p: (p.seconds_since_activity is None, -(p.seconds_since_activity or 0)))
    return pulses


# The actual, primary target this module exists for (found 2026-09-09, VooDoo direct): not a
# technical turn-stall (agent.turn_liveness.TurnLivenessWatchdog already handles that, faster and
# more precisely, and is a separate signal MEDIC should hook rather than re-derive) -- a
# *delegated mission going silent for hours* while the underlying process may still be technically
# alive. Distinct from both the top-level heartbeat above and the supervision layer's kanban
# worker/observer PID-death detection: this checks whether anyone has actually REPORTED anything
# on an active task, not whether a process is running. Real, already-existing kanban columns:
# task_comments.created_at (a human-readable status update) and tasks.status.
# Tuned against real dispatch cadence data (2026-09-10, via independent review of the Decision 10
# ladder wiring): a live trace of this install's own real kanban board found 6 genuinely HEALTHY,
# zero-comment runs (completed/review_requested/reclaimed/timed_out/crashed -- normal outcomes,
# not silent failures) that ran 30-90+ minutes without a single comment before finishing on their
# own; average silent-but-healthy duration was ~86 minutes, max observed 5.1 hours. A 30-minute
# threshold would have paged a real director and dispatched a real Claude worker against every one
# of those while they were still healthily in flight. VooDoo's own original complaint (the reason
# this signal exists at all) was framed in HOURS ("we would go several hours... until I asked"),
# not minutes -- 90 minutes is chosen as a real, data-informed middle ground: comfortably past the
# observed healthy-completion range, while still catching a genuinely multi-hour silence well
# before VooDoo would otherwise have to ask. This does not eliminate false positives on a
# legitimately slow-but-healthy multi-hour run (no static per-task threshold can, without knowing
# in advance whether a currently-silent task is about to finish or is genuinely stuck) -- it
# meaningfully reduces their rate relative to the original 30-minute default. Still a tuning
# parameter, not a fixed law; adjust again as more real dispatch data accumulates.
DEFAULT_MISSION_SILENCE_SECONDS = 90 * 60

# Statuses where silence is meaningful: 'running' is active execution; 'blocked' is exactly the
# "something went wrong" state VooDoo's complaint describes -- a blocked task with no comment
# explaining why, sitting for hours, is the failure mode itself, not merely adjacent to it.
_SILENCE_WATCHED_STATUSES = ("running", "blocked")


@dataclass(frozen=True)
class MissionSilencePulse:
    task_id: str
    assignee: str | None
    status: str
    current_run_id: int | None
    last_reported_at: float | None
    seconds_since_report: float | None
    silent: bool
    is_active_worker: bool


def check_mission_silence(
    conn: Any, *, now: float | None = None, silence_after_seconds: float = DEFAULT_MISSION_SILENCE_SECONDS,
) -> list[MissionSilencePulse]:
    """Pure read: every active/blocked kanban task's reporting silence, worst-first.

    ``last_reported_at`` is the most recent of the task's own CURRENT RUN start and its newest
    ``task_comments.created_at`` -- a task that started 2 hours ago but got a comment 5 minutes ago
    is NOT silent; a task with zero comments ever is judged from its own run-start time, not
    treated as perpetually silent or perpetually fresh. ``conn`` is any DB-API-ish connection
    exposing ``execute`` (a real kanban ``sqlite3.Connection``, or an equivalent test double)
    against the standard kanban schema (``tasks``, ``task_comments``, ``task_runs``).

    "Current run start" is ``MAX(task_runs.started_at)`` for the task, falling back to
    ``tasks.started_at`` only if it has never had a real run -- found by independent review, a
    real, serious bug: ``tasks.started_at`` is written ONCE via ``COALESCE(started_at, ?)`` on the
    task's very first claim and is NEVER refreshed on a later re-claim (confirmed directly against
    ``hermes_cli/kanban_db.py``'s own claim logic), while ``task_runs.started_at`` genuinely IS
    fresh per attempt (a new row every claim). Anchoring on the stale column meant the exact
    corrective action MEDIC's own Tier 0 alert asks a human to take -- unblock and resume a stuck
    task -- made that task look immediately silent again (inheriting however many days of staleness
    the ORIGINAL claim accrued), escalating a Tier 2 page and a real Tier 3 Claude dispatch against
    a worker that had been running for only minutes. Live-traced on this install's own real board:
    20 of 24 real blocked tasks would have hit exactly this the moment anyone resumed them.

    Excludes tasks MEDIC itself created (``created_by = 'medic'``) -- found by independent review
    of the Decision 10 ladder wiring: MEDIC's own Tier 2/3 dispatch (`agent.medic_escalation`)
    creates real kanban tasks, which -- once claimed (`running`) or failed (`blocked`) -- are
    exactly the shape this function watches. Without this exclusion, MEDIC's own remediation work
    going quiet for the silence threshold would open a NEW incident about itself, which the ladder would
    escalate into MORE Tier 2/3 dispatches, a real, confirmed self-amplifying doubling loop.
    """
    now = time.time() if now is None else now
    placeholders = ",".join("?" for _ in _SILENCE_WATCHED_STATUSES)
    rows = conn.execute(
        f"""
        SELECT t.id, t.assignee, t.status, t.current_run_id,
               (SELECT MAX(r.started_at) FROM task_runs r WHERE r.task_id = t.id) AS run_started_at,
               t.started_at AS task_started_at,
               (SELECT MAX(c.created_at) FROM task_comments c WHERE c.task_id = t.id) AS last_comment_at
        FROM tasks t
        WHERE t.status IN ({placeholders}) AND (t.created_by IS NULL OR t.created_by != 'medic')
        """,
        _SILENCE_WATCHED_STATUSES,
    ).fetchall()

    def _safe_float(value: Any) -> float | None:
        if value is None:
            return None
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        # math.isfinite, not just a successful float() parse -- found by a fifth independent
        # review round: SQLite's dynamic typing permits a string like "nan"/"inf"/"1e999" in a
        # REAL column, and float() parses all three successfully (no ValueError/TypeError), so
        # they'd otherwise slip through as real candidates. nan poisons max() outright (nan
        # compares False to everything, silently suppressing detection forever if it's the first
        # candidate); -inf/inf produce a nonsensical seconds_since_report that can either
        # permanently mask real silence or permanently false-positive page a real director. Same
        # "can't prove liveness either way -> not silent" conservative treatment as any other
        # corrupt value here, never defaults to True/silent for a data-integrity anomaly.
        return parsed if math.isfinite(parsed) else None

    pulses: list[MissionSilencePulse] = []
    for row in rows:
        task_id, assignee, status, current_run_id, run_started_at, task_started_at, last_comment_at = (
            row[0], row[1], row[2], row[3], row[4], row[5], row[6],
        )
        # Ground truth (t_b95821c1, ULTRON design decision, found live on this install: real
        # blocked/no-current-run tasks -- t_254c44e8, t_6a3bfc75, t_9b70b742 -- were misrouted as
        # "an unreachable ACTIVE worker" needing revival, when they were genuinely blocked awaiting
        # a human decision, not silently-stalled active execution). A task counts as a genuine
        # active worker ONLY when its status says running AND it actually has a current run
        # pointer -- "status == running" alone is not sufficient: a data inconsistency (status
        # says running, current_run_id is NULL -- no real run to speak of) must fail closed to
        # "not an active worker," never silently trusted as one. `blocked` is never an active
        # worker by construction (no current execution, by definition). This does NOT change
        # whether the task is silence-flagged at all (Tier 0 still surfaces aged blocked work,
        # VooDoo's own original "surface it" purpose is preserved) -- only whether it's framed and
        # treated as "an active worker gone silent" versus "blocked, needs governance attention."
        is_active_worker = status == "running" and current_run_id is not None
        # Converted independently, not as one list comprehension/COALESCE over these columns -- a
        # comprehension aborts entirely on the FIRST bad value, discarding a perfectly good one
        # right alongside it (found by independent review: a corrupt started_at silently threw
        # away a real, valid task_comments timestamp, hiding genuine hours-long silence -- the
        # exact failure this function exists to catch). A SECOND independent review round found
        # the SAME shadowing bug reintroduced ONE LEVEL EARLIER: an initial version of the
        # run_started_at/task_started_at freshness fix used SQL-level COALESCE(run, task) to pick
        # one anchor -- but SQLite's COALESCE only falls back on NULL, not on a merely-unparseable
        # value, so a corrupt task_runs.started_at would have silently shadowed a perfectly good
        # tasks.started_at before _safe_float ever got a chance to rescue it. Both are now
        # selected and converted independently, alongside the comment timestamp, so any ONE
        # corrupt column never poisons the other two real, valid candidates.
        candidates = [
            v for v in (_safe_float(run_started_at), _safe_float(task_started_at), _safe_float(last_comment_at))
            if v is not None
        ]
        if not candidates:
            pulses.append(MissionSilencePulse(
                task_id, assignee, status, current_run_id, None, None,
                silent=False, is_active_worker=is_active_worker,
            ))
            continue
        last_reported_at = max(candidates)
        seconds_since = now - last_reported_at
        pulses.append(MissionSilencePulse(
            task_id, assignee, status, current_run_id, last_reported_at, seconds_since,
            silent=seconds_since >= silence_after_seconds, is_active_worker=is_active_worker,
        ))
    pulses.sort(key=lambda p: (p.seconds_since_report is None, -(p.seconds_since_report or 0)))
    return pulses


# ── Milestone 2's connector: signals + heartbeat/silence checks -> PulseSnapshot -> is_911 ->
# IncidentLedger.observe, in one real housekeeping-chore-shaped tick. This is where the
# design gap flagged during Milestone 2's review is resolved: MEDIC tracks every currently-open
# top-level session's own missed-heartbeat-cycle count independently (the ledger is already
# session_id-keyed; that's the natural fit -- a single "current session" concept doesn't survive
# multiple concurrently-open top-level sessions, which this install already runs). The cycle
# counter is the one piece of state that must survive across ticks (``check_top_level_heartbeats``
# is deliberately a stateless, single-sweep elapsed-time read); everything else here is pure,
# recomputed fresh every tick from real, durable sources (the events log, the sessions table, the
# kanban DB) -- there is nothing else this connector itself needs to remember.
#
# Deliberately NOT handled yet, stated plainly rather than silently assumed:
#   - ``child_stale`` detection has no real source wired to it here -- that's Milestone 3's
#     overlap-resolution work (consuming ``supervision.incident_pipeline.list_incidents()``),
#     not yet built. A tick always reports it as False, matching agent.medic_pulse's own
#     already-documented v1 scope for that field.
#   - Tier 0-3 dispatch (notification, revival, escalation) is NOT triggered from here. This
#     connector's whole job is detection -> ledger, per the plan's own Milestone 2 scope; deciding
#     what to DO about a newly-opened incident is Milestone 6's job (needs the still-unbuilt
#     notification path and the still-unverified "next director in chain" resolution) and must not
#     be bolted on ahead of it on an assumption.


@dataclass(frozen=True)
class MedicWatcherState:
    """The only state this connector needs to carry across housekeeping ticks.

    Immutable and returned fresh each tick (never mutated in place) -- the same discipline as
    every other MEDIC dataclass in this rebuild. A gateway restart resets it to
    ``initial_watcher_state()``, which is correct, not a gap: a fresh process has no basis for
    "already missed N cycles" claims about a session it hasn't observed yet, same as a
    brand-new/never-touched session already being treated as not-stale by
    ``check_top_level_heartbeats`` itself.
    """

    missed_heartbeat_cycles: Mapping[str, int] = field(default_factory=dict)
    last_signal_ts: float = 0.0


def initial_watcher_state(*, now: float | None = None) -> MedicWatcherState:
    """Fresh state for a cold start -- no cursor persists across a gateway restart yet.

    Defaults to seeding ``last_signal_ts`` with the real current time, not 0.0: found by
    independent review, a bare 0.0 default means the FIRST tick after every restart reads
    ``medic/events.jsonl`` from its very beginning -- for an install with real guardrail-halt
    history, that would re-open a long-since-resolved incident from a months-old event, not just
    re-confirm still-open ones. Pass ``now=0.0`` explicitly only when full replay is genuinely
    wanted (e.g. a test that records a synthetic event via a real ``time.time()`` call and then
    immediately builds state needs to see that event, which the safe default would otherwise
    exclude).
    """
    return MedicWatcherState(last_signal_ts=time.time() if now is None else now)


@dataclass(frozen=True)
class WatcherTickResult:
    state: MedicWatcherState
    new_incidents: tuple[Incident, ...]


def run_watcher_tick(
    *,
    session_db: Any,
    kanban_conn: Any,
    ledger: IncidentLedger,
    state: MedicWatcherState,
    now: float | None = None,
) -> WatcherTickResult:
    """One real housekeeping-chore tick: detect, then open (never resolve, never notify, never
    act) any newly-triggered incidents in the durable ledger.

    ``session_db``/``kanban_conn`` are passed straight through to ``check_top_level_heartbeats``/
    ``check_mission_silence`` -- same DB-API-ish duck-typing those already require, real
    ``SessionDB``/kanban ``sqlite3.Connection`` in production, real in-memory sqlite in tests.
    ``ledger`` is whatever ``IncidentLedger`` the caller wants observations durably recorded
    into (``agent.medic_incidents.default_incident_ledger()`` in production).

    Returns the newly-opened incidents from THIS tick only (an incident that was already open
    and gets re-confirmed is not "new" -- ``IncidentLedger.observe`` itself already returns the
    existing, unchanged incident for that case) and the updated state to pass into the next tick.
    """
    now = time.time() if now is None else now
    observed_at = datetime.fromtimestamp(now, tz=timezone.utc)
    new_incidents: list[Incident] = []

    # Phase 1 -- pure, no ledger interaction at all: compute the cross-tick counter state and
    # collect every (identity, snapshot, events) that actually needs incident evaluation. This
    # phase must ALWAYS complete and its results must ALWAYS be returned, even if phase 2/3 below
    # fail -- found by independent review: the original version read ledger.active() FIRST, so a
    # corrupt ledger line (a real, reachable state -- IncidentLedger._entries() raises on one) or
    # a single unsafe event field crashed the whole tick before the counter was ever computed,
    # silently discarding it. Since the counter can only reach DEFAULT_MISSED_CYCLES_THRESHOLD by
    # accumulating across consecutive ticks, a repeatable failure here would have permanently
    # capped it at 1 forever -- heartbeat_loss detection dead while nothing outwardly looked wrong
    # (gateway/run.py's own housekeeping-chore wrapper catches and logs a raise here at DEBUG
    # level, i.e. silently, which is exactly the failure mode MEDIC exists to catch, not lean on).
    #
    # Only ``tool_guardrail_halt`` events are consumed here -- ``turn_liveness_abort`` events are
    # deliberately left unread (via the ``kinds`` filter): this connector has no PulseSnapshot
    # field or incident-observation branch for them yet (real future work, not this milestone's
    # scope). IMPORTANT, found by a second independent review round: ``last_signal_ts`` below is
    # this connector's OWN, PRIVATE cursor, scoped ONLY to the kind it actually consumes -- it must
    # NEVER be reused as a starting point for reading any other kind. Because it advances to the
    # latest GUARDRAIL timestamp seen, a turn_liveness_abort event that occurred chronologically
    # BEFORE that guardrail event would be incorrectly skipped if some future consumer naively
    # started reading turn_liveness_abort events from this same cursor value. A future consumer of
    # a different kind must maintain its own, independent cursor (starting from 0.0, or its own
    # persisted position) -- see test_last_signal_ts_must_not_be_reused_as_a_cursor_for_a_different_kind.
    events = read_events_since(state.last_signal_ts, kinds={"tool_guardrail_halt"})
    events_by_session: dict[str, list[dict]] = {}
    latest_event_ts = state.last_signal_ts
    for event in events:
        events_by_session.setdefault(event.get("session_id") or "", []).append(event)
        event_ts = event.get("ts")
        if isinstance(event_ts, (int, float)) and event_ts > latest_event_ts:
            latest_event_ts = event_ts
    # read_events_since's own boundary is inclusive (ts >= since_ts) -- nudged strictly past the
    # latest ts actually seen this tick so the same boundary event isn't re-read forever.
    next_signal_ts = latest_event_ts + 1e-6 if events else state.last_signal_ts

    pending: list[tuple[str, PulseSnapshot, list[dict]]] = []

    # Both real DB reads below are guarded individually -- found by a second independent review
    # round: the first version of this "Phase 1 always completes" claim was false, since
    # check_top_level_heartbeats/check_mission_silence each do a bare .execute() that CAN raise
    # (a locked DB, a not-yet-provisioned kanban schema) and neither call was wrapped, so the exact
    # same class of bug this phase split was meant to fix -- a raise discarding the whole tick's
    # state before new_state is ever built -- was simply reachable one call earlier than before.
    # On failure, the heartbeat counter is carried forward UNCHANGED (not reset to empty): we don't
    # know which sessions are still open, so resetting would silently erase real progress toward
    # DEFAULT_MISSED_CYCLES_THRESHOLD on every transient hiccup, which is worse than just skipping
    # this tick's contribution.
    new_missed_cycles: dict[str, int] = {}
    try:
        heartbeat_pulses = check_top_level_heartbeats(session_db, now=now)
    except Exception:
        logger.exception("medic_watcher: check_top_level_heartbeats failed this tick")
        heartbeat_pulses = []
        new_missed_cycles.update(state.missed_heartbeat_cycles)
    for pulse in heartbeat_pulses:
        prior_cycles = state.missed_heartbeat_cycles.get(pulse.session_id, 0)
        cycles = prior_cycles + 1 if pulse.stale else 0
        new_missed_cycles[pulse.session_id] = cycles
        session_events = events_by_session.pop(pulse.session_id, [])
        snapshot = PulseSnapshot(
            heartbeat_ok=not pulse.stale,
            missed_heartbeat_cycles=cycles,
            child_stale=False,  # not wired yet -- see the module-level note above
            tool_guardrail_block=any(e.get("kind") == "tool_guardrail_halt" for e in session_events),
            process_alive=True,  # always true by construction, v1 scope (agent.medic_pulse)
            heartbeat_source_observed_at=pulse.last_activity_at,
        )
        if is_911(snapshot):
            pending.append((pulse.session_id, snapshot, session_events))

    # Any remaining guardrail-halt events belong to a session with no OPEN top-level heartbeat
    # pulse right now (a delegated child's own session, or a top-level session that ended between
    # the halt and this tick) -- the guardrail circuit breaker is a real-time, unconditional
    # trigger regardless of which kind of session it fired on, so it must not be silently dropped
    # just because that session isn't in this tick's top-level heartbeat sweep.
    for session_id, session_events in events_by_session.items():
        if not session_id or not any(e.get("kind") == "tool_guardrail_halt" for e in session_events):
            continue
        snapshot = PulseSnapshot(
            heartbeat_ok=True, missed_heartbeat_cycles=0, child_stale=False,
            tool_guardrail_block=True, process_alive=True,
        )
        pending.append((session_id, snapshot, session_events))

    # Mission silence -- keyed by task_id, not a session_id (the ledger's identity key is a
    # generic string; a silently-stuck kanban task is exactly as much an incident subject as a
    # real agent session is). This is the actual primary Job 1 signal (VooDoo direct correction).
    # No cross-tick state of its own to preserve on failure (unlike the heartbeat counter above) --
    # a failed read here just means no mission-silence pulses are evaluated THIS tick, guarded the
    # same way for the same reason: this bare .execute() can raise too.
    try:
        silence_pulses = check_mission_silence(kanban_conn, now=now)
    except Exception:
        logger.exception("medic_watcher: check_mission_silence failed this tick")
        silence_pulses = []
    for pulse in silence_pulses:
        if not pulse.silent:
            continue
        snapshot = PulseSnapshot(
            heartbeat_ok=True, missed_heartbeat_cycles=0, child_stale=False,
            tool_guardrail_block=False, process_alive=True, mission_silent=True,
            heartbeat_source_observed_at=pulse.last_reported_at,
        )
        pending.append((pulse.task_id, snapshot, []))

    new_state = MedicWatcherState(missed_heartbeat_cycles=new_missed_cycles, last_signal_ts=next_signal_ts)

    # Phase 2 -- read the ledger's current open-incident set exactly once. A failure here (a
    # corrupt ledger line, disk trouble) means we can't safely tell "new" from "already open" for
    # ANYTHING this tick; skip incident dispatch entirely rather than guess, but Phase 1's state is
    # still returned untouched above -- the counter keeps advancing correctly regardless.
    try:
        already_open_ids = {item.incident_id for item in ledger.active()}
    except Exception:
        logger.exception("medic_watcher: could not read incident ledger state; skipping incident dispatch this tick")
        return WatcherTickResult(state=new_state, new_incidents=())

    # Phase 3 -- per-identity, independently guarded: one bad event (e.g. an unsafe tool_name/code
    # that TriggerObservation's own validation rejects) or one ledger write failure must not stop
    # every OTHER identity in this same tick from being correctly evaluated and reported.
    for identity, snapshot, identity_events in pending:
        try:
            for trigger in observations_from_snapshot(identity, snapshot, identity_events):
                incident = ledger.observe(identity, trigger, observed_at=observed_at)
                if incident is not None and incident.incident_id not in already_open_ids:
                    already_open_ids.add(incident.incident_id)
                    new_incidents.append(incident)
        except Exception:
            logger.exception("medic_watcher: incident dispatch failed for %r this tick", identity)

    return WatcherTickResult(state=new_state, new_incidents=tuple(new_incidents))
