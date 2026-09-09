"""Independent PID-identity detector. Persists incidents only; never delivers."""
from __future__ import annotations
import argparse, json, os, sqlite3, subprocess, time, traceback
from pathlib import Path
from supervision.incident_pipeline import ingest


def _write_detector_error(sandbox_root: Path, task_id: str, run_id: str, context: str, exc: Exception) -> None:
    """Best-effort crash trace. This process's stdout/stderr are DEVNULL'd by
    the spawner and nothing waits on its exit code, so an unhandled exception
    here is otherwise completely invisible -- exactly the failure mode this
    detector exists to catch when it happens to something else. Written next
    to the ready-file (same sandbox root) so it's discoverable without any
    new plumbing.
    """
    try:
        error_file = sandbox_root / f".detector-error-{task_id}-{run_id}"
        error_file.write_text(json.dumps({
            "context": context, "error": repr(exc),
            "traceback": traceback.format_exc(), "ts": time.time(),
        }))
    except OSError:
        pass

# A worker exits its own process cleanly and intentionally for several
# reasons besides finishing outright: blocking on human input
# (kanban_block -> outcome='blocked'), handing off for review
# (kanban_request_review -> outcome='review_requested'), a reviewer sending
# work back to the implementer (kanban_request_changes ->
# outcome='changes_requested'), self-scheduling a resume
# (outcome='scheduled'), or hitting a provider rate/billing wall
# (outcome='rate_limited' -- the worker itself deliberately exits with
# KANBAN_RATE_LIMIT_EXIT_CODE when it recognizes the failure as a quota
# wall; the dispatcher's own _record_task_failure explicitly treats this
# as neutral, NOT a task failure, so the supervision layer must not treat
# it as a crash either). Confirmed against every path that writes
# task_runs.outcome across the whole repo (not just kanban_db.py), and
# cross-checked against the codebase's own outcome-classification tables
# (kanban_db.py's _RUN_OUTCOME_TERMINAL_STATUS, goals.py's
# _KANBAN_TERMINAL_STATUSES, kanban_db_dispatch.py's
# _classify_worker_exit), which already treat these as legitimate clean
# terminal handoffs.
#
# This allowlist has been incomplete THREE times already: v1 only
# suppressed 'completed'; v2 added blocked/review_requested/scheduled but
# missed changes_requested; v3 added that but missed rate_limited -- each
# time found by the NEXT independent review pass, after the previous pass
# had already declared it complete. Deliberately an explicit allowlist,
# not "everything except the known failure outcomes": an unrecognized
# future outcome value should keep firing the alert (report-by-default is
# the safe failure direction for a supervision system) rather than
# silently joining an inverted exclude list.
#
# Confirmed intentionally excluded, not merely overlooked: 'reclaimed' (the
# DISPATCHER detected the worker as dead and reclaimed the task -- exactly
# the anomaly this detector exists to also catch, harmlessly deduplicated
# against the dispatcher's own report if both fire), 'stale' (the
# dispatcher kills a worker after no heartbeat -- a real anomaly, not a
# clean exit), 'gave_up' (the dispatcher's own circuit breaker giving up
# after repeated failures, not the worker exiting on its own), and
# 'crashed'/'timed_out'/'spawn_failed' (genuine failures).
CLEAN_WORKER_EXIT_OUTCOMES = frozenset({
    "completed", "blocked", "review_requested", "changes_requested", "scheduled",
    "rate_limited",
})


def worker_run_outcome(ledger_db: Path, task_id: str, run_id: str, *, timeout: float, interval: float) -> str | None:
    """Poll task_runs for a terminal outcome after the worker PID disappears.

    A PID vanishing means the process exited -- for ANY reason, including a
    completely normal, successful finish. Without this check every clean task
    completion looked identical to a crash and fired a false worker_lost
    incident. Returns the outcome string once task_runs records one, or None
    if nothing terminal shows up within the grace window (a genuine anomaly:
    the worker is gone but the dispatcher never recorded why).
    """
    try:
        run_pk = int(run_id)
    except (TypeError, ValueError):
        return None
    deadline = time.monotonic() + timeout
    while True:
        try:
            with sqlite3.connect(str(ledger_db), timeout=5.0) as conn:
                row = conn.execute(
                    "SELECT outcome FROM task_runs WHERE id=? AND task_id=?",
                    (run_pk, task_id),
                ).fetchone()
        except sqlite3.Error:
            row = None
        if row is not None and row[0]:
            return str(row[0])
        if time.monotonic() >= deadline:
            return None
        time.sleep(interval)

def process_start_identity(pid: int) -> str | None:
    """Start-time identity of a live, non-zombie process, or None.

    A killed process becomes a zombie (state 'Z') until its real parent
    reaps it via waitpid -- and until that happens, ``ps -p <pid>`` keeps
    reporting it as present, with its ORIGINAL start time, indistinguishable
    from a genuinely running process. This detector is deliberately spawned
    in its own process group (so a crashing worker can't take it down too),
    which also means it is NOT the worker's parent and cannot reap it
    itself -- it can only watch. Without this check it kept polling a `ps`
    that kept lying, and never noticed a direct SIGKILL until the
    dispatcher's own, much slower periodic sweep happened to reap the
    zombie first: confirmed live, a real kill took 51 seconds to be
    detected instead of the ~2-3s this loop is designed for (found via an
    actual end-to-end kill test, 2026-09-09, not just code review).
    ``ps -o stat=`` reports 'Z' for a zombie immediately, before reaping --
    treating that state as "not really there" closes the gap.
    """
    try:
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "stat=,lstart="], capture_output=True,
            text=True, timeout=2, check=True)
    except (OSError, subprocess.SubprocessError):
        return None
    line = result.stdout.strip()
    if not line:
        return None
    stat, _, start = line.partition(" ")
    if stat.startswith("Z"):
        return None
    start = start.strip()
    return start or None

def same_process(pid: int, expected_start: str) -> bool:
    return bool(expected_start) and process_start_identity(pid) == expected_start

# A single failed ps(1) call (EPERM, transient timeout under host load, `ps`
# briefly unavailable) looked identical to real process death and fired
# immediately on one poll -- exactly the condition most likely under the kind
# of host stress that's also worth watching accurately (found by independent
# review 2026-09-07). Require consecutive negative polls before treating it
# as genuine. At the default 0.1s interval this is a ~0.3-0.4s debounce,
# negligible against the ≤30s detection requirement.
CONSECUTIVE_DEATH_POLLS = 4

def main() -> int:
    parser=argparse.ArgumentParser()
    parser.add_argument('--sandbox-root', type=Path, required=True)
    parser.add_argument('--ledger-db', type=Path, required=True)
    parser.add_argument('--task-id', required=True); parser.add_argument('--run-id', required=True)
    parser.add_argument('--event-id', required=True)
    parser.add_argument('--observer-pid', type=int, required=True); parser.add_argument('--observer-start', required=True)
    parser.add_argument('--worker-pid', type=int, required=True); parser.add_argument('--worker-start', required=True)
    parser.add_argument('--ready-file', type=Path, required=True)
    parser.add_argument('--interval', type=float, default=0.1)
    args=parser.parse_args()
    root=args.sandbox_root.resolve()
    if not root.is_dir() or args.ledger_db.resolve().parent != root or args.ready_file.resolve().parent != root:
        raise SystemExit('fail closed: ledger and readiness file must be directly inside sandbox root')
    if os.getpgid(0) == os.getpgid(args.observer_pid):
        raise SystemExit('independent detector must have a separate process group')
    incarnation = process_start_identity(os.getpid())
    source = f'independent-detector:{args.task_id}:{args.run_id}:{os.getpid()}:{incarnation}'
    args.ready_file.write_text(json.dumps({'pid':os.getpid(),'pgid':os.getpgid(0),'start':incarnation,'source':source}))
    cursor=1; observer_reported=False
    observer_fail_streak=0; worker_fail_streak=0
    while True:
        observer_fail_streak = 0 if same_process(args.observer_pid,args.observer_start) else observer_fail_streak+1
        worker_fail_streak = 0 if same_process(args.worker_pid,args.worker_start) else worker_fail_streak+1
        if observer_fail_streak >= CONSECUTIVE_DEATH_POLLS and not observer_reported:
            try:
                ingest(args.ledger_db, {'source':source,'cursor':cursor,
                    'task_id':args.task_id,'run_id':args.run_id,
                    'event_id':args.event_id + ':observer','cause':'observer_lost'})
            except Exception as exc:
                # Leave observer_reported False so a transient failure (e.g.
                # lock contention right after a schema migration) gets
                # retried on the next poll instead of being given up on
                # silently.
                _write_detector_error(root, args.task_id, args.run_id, 'observer_lost', exc)
            else:
                cursor += 1; observer_reported=True
        if worker_fail_streak >= CONSECUTIVE_DEATH_POLLS:
            outcome = worker_run_outcome(args.ledger_db, args.task_id, args.run_id,
                                          timeout=2.0, interval=0.1)
            if outcome in CLEAN_WORKER_EXIT_OUTCOMES:
                return 0
            try:
                ingest(args.ledger_db, {'source':source,'cursor':cursor,
                    'task_id':args.task_id,'run_id':args.run_id,
                    'event_id':args.event_id,'cause':'worker_lost'})
            except Exception as exc:
                _write_detector_error(root, args.task_id, args.run_id, 'worker_lost', exc)
                return 1
            return 0
        time.sleep(args.interval)

if __name__ == '__main__': raise SystemExit(main())