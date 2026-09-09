"""Native production supervisor: independent detector + kanban_notify_subs delivery.

Replaces the ad hoc mission-watcher scripts. Ledger tables live in the C2
board DB. Delivery stays disarmed until a live kanban_notify_subs row matches
the claimed route. No separate incident DB. No approved_routes table.
"""
from __future__ import annotations

import logging
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

_DETECTOR_CHILDREN: dict[str, subprocess.Popen] = {}
_DETECTOR_CURSOR = 1
# Guards _DETECTOR_CURSOR's read-then-write increment. No live call path
# hits this concurrently today (detect_crashed_workers' sweep is sequential),
# but the identical unguarded pattern in tools/process_registry.py was a
# confirmed, reproduced bug (independent review 2026-09-07) -- cheap
# insurance against the same class of bug here if a caller ever becomes
# concurrent.
_DETECTOR_CURSOR_LOCK = threading.Lock()


def board_db_path(board: Optional[str] = None) -> Path:
    from hermes_cli.kanban_db import kanban_db_path
    from supervision.incident_pipeline import DEFAULT_BOARD
    return Path(kanban_db_path(board=board or DEFAULT_BOARD))


def ingest_event(
    *,
    source: str,
    cursor: int,
    task_id: str,
    run_id: str,
    event_id: str,
    cause: str,
    board: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> dict:
    from supervision.incident_pipeline import ingest
    path = Path(db_path) if db_path is not None else board_db_path(board)
    return ingest(
        path,
        {
            "source": source,
            "cursor": int(cursor),
            "task_id": str(task_id),
            "run_id": str(run_id),
            "event_id": str(event_id),
            "cause": str(cause),
        },
    )


def _process_start(pid: int) -> Optional[str]:
    from supervision.independent_detector import process_start_identity
    return process_start_identity(pid)


def spawn_independent_detector(
    *,
    task_id: str,
    run_id: str,
    worker_pid: int,
    board: Optional[str] = None,
    db_path: Optional[Path] = None,
    conn: Any = None,
) -> Optional[int]:
    """Start a separate-process-group detector for one worker. Best-effort.

    Fail-closed: missing identity or spawn error never blocks the worker.
    Ledger path is the live board DB (from ``conn`` / ``db_path``), never a
    default c2 file guessed from HOME.
    """
    if not worker_pid or worker_pid <= 0:
        return None
    key = f"{task_id}:{run_id}"
    existing = _DETECTOR_CHILDREN.get(key)
    if existing is not None and existing.poll() is None:
        return existing.pid
    worker_start = _process_start(int(worker_pid))
    if not worker_start:
        # Since process_start_identity() now treats a zombie as "not really
        # there" (2026-09-09 fix), a worker that crashes essentially
        # instantly -- already a zombie in the dispatcher's own process
        # table by the time this runs -- fails closed here instead of
        # spawning a detector. That detector would have been doomed anyway:
        # its own poll loop would see the same permanently-stale ps state
        # forever and never fire, so this narrow race still ultimately
        # depends on the dispatcher's own slower crash sweep as backstop,
        # same as before this fix (found by independent review).
        logger.debug("supervision: worker %s has no start identity; detector not spawned", worker_pid)
        return None
    if db_path is None and conn is not None:
        from supervision.incident_pipeline import db_path_from_conn
        db_path = db_path_from_conn(conn)
    resolved = Path(db_path) if db_path is not None else board_db_path(board)
    sandbox_root = resolved.parent
    ready = sandbox_root / f".detector-ready-{task_id}-{run_id}"
    detector_src = Path(__file__).resolve().parent / "independent_detector.py"
    observer_pid = os.getpid()
    observer_start = _process_start(observer_pid) or "unknown"
    try:
        env = os.environ.copy()
        repo_root = str(Path(__file__).resolve().parent.parent)
        env["PYTHONPATH"] = repo_root + os.pathsep + env.get("PYTHONPATH", "")
        child = subprocess.Popen(
            [
                sys.executable, "-B", str(detector_src),
                "--sandbox-root", str(sandbox_root),
                "--ledger-db", str(resolved),
                "--task-id", str(task_id),
                "--run-id", str(run_id),
                "--event-id", f"worker-{task_id}-{run_id}",
                "--observer-pid", str(observer_pid),
                "--observer-start", observer_start,
                "--worker-pid", str(int(worker_pid)),
                "--worker-start", worker_start,
                "--ready-file", str(ready),
                "--interval", "0.1",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            env=env,
        )
    except OSError as exc:
        logger.warning("supervision: independent detector spawn failed for %s: %s", task_id, exc)
        return None
    _DETECTOR_CHILDREN[key] = child
    return child.pid


def note_worker_lost(
    *,
    task_id: str,
    run_id: str,
    event_id: str,
    board: Optional[str] = None,
    db_path: Optional[Path] = None,
    conn: Any = None,
) -> None:
    global _DETECTOR_CURSOR
    if db_path is None and conn is not None:
        from supervision.incident_pipeline import db_path_from_conn
        db_path = db_path_from_conn(conn)
    with _DETECTOR_CURSOR_LOCK:
        cursor = _DETECTOR_CURSOR
        _DETECTOR_CURSOR += 1
    try:
        ingest_event(
            source=f"dispatcher:{task_id}:{run_id}:{os.getpid()}",
            cursor=cursor,
            task_id=task_id,
            run_id=str(run_id),
            event_id=event_id,
            cause="worker_lost",
            board=board,
            db_path=db_path,
        )
    except Exception:
        logger.exception("supervision: failed to ingest worker_lost for %s", task_id)


def route_for_sub(sub: dict) -> str:
    from supervision.incident_pipeline import encode_route_part
    platform = encode_route_part(str(sub.get("platform") or "").strip().lower())
    chat_id = encode_route_part(str(sub.get("chat_id") or "").strip())
    thread_id_raw = str(sub.get("thread_id") or "")
    if thread_id_raw:
        return f"{platform}:{chat_id}:{encode_route_part(thread_id_raw)}"
    return f"{platform}:{chat_id}"


def drain_outbox_for_task(task_id: str, sub: dict, *, board: Optional[str] = None) -> list[dict]:
    """Claim pending outbox rows whose task matches this live subscription.

    Delivery stays leased until the notifier acknowledges after a successful
    kanban_notify_subs send. Missing/mismatched subs fail closed.
    """
    from supervision.incident_pipeline import claim_delivery
    claimed: list[dict] = []
    route = route_for_sub(sub)
    path = board_db_path(board)
    # Loop until claim_delivery itself says nothing is left, instead of
    # pre-computing a "how many are pending" count to size the loop.
    # Count-based sizing needed its own definition of "still pending" that
    # kept drifting out of sync with claim_delivery's real reclaim logic --
    # first via the legacy outbox.state column (any one subscriber's ack
    # flipped it for everyone, found by an earlier independent review),
    # then via a bare-NOT-EXISTS count that treated a stuck, expired-lease
    # delivery row as "already handled" and undercounted the backlog
    # (found alongside the sibling has_pending_outbox fix for the exact
    # same defect). claim_delivery is the one source of truth for "is
    # there another row THIS route can claim right now" -- ask it
    # directly, repeatedly, until it says no. The ceiling is defense in
    # depth against any future bug making it return non-None forever, not
    # an expected backlog size.
    for _ in range(1000):
        try:
            row = claim_delivery(path, route=route, approved=True, task_id=task_id)
        except PermissionError:
            break
        except Exception:
            logger.exception("supervision: claim_delivery failed for %s", task_id)
            break
        if row is None:
            break
        claimed.append(row)
    return claimed


def route_still_approved(task_id: str, sub: dict, *, board: Optional[str] = None) -> bool:
    """Right-now liveness re-check -- call this immediately before the actual
    send, not only at claim/ack time (see incident_pipeline.route_is_approved)."""
    from supervision.incident_pipeline import route_is_approved
    try:
        return route_is_approved(board_db_path(board), task_id=task_id, route=route_for_sub(sub))
    except Exception:
        logger.exception("supervision: route liveness re-check failed for %s", task_id)
        return False


def acknowledge_claimed(row: dict, sub: dict, *, board: Optional[str] = None) -> None:
    from supervision.incident_pipeline import acknowledge_delivery
    acknowledge_delivery(
        board_db_path(board),
        outbox_id=int(row["id"]),
        route=route_for_sub(sub),
        approved=True,
    )


def format_incident_message(row: dict, *, title: str = "") -> str:
    cause = str(row.get("cause") or "incident")
    task_id = row.get("task_id")
    run_id = row.get("run_id")
    suffix = f" — {title}" if title else ""
    if cause == "watch_disabled":
        return f"⚠ Kanban {task_id} watch-cap exhausted; fallback supervision active{suffix}"
    if cause == "worker_lost":
        return f"✖ Kanban {task_id} worker lost (run {run_id}); independent detector recorded it{suffix}"
    if cause == "observer_lost":
        return f"⚠ Kanban {task_id} observer/supervisor lost; secondary detector remains{suffix}"
    return f"⚠ Kanban {task_id} supervision incident {cause}{suffix}"
