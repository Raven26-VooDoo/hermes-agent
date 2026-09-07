"""Independent PID-identity detector. Persists incidents only; never delivers."""
from __future__ import annotations
import argparse, json, os, subprocess, time
from pathlib import Path
from supervision.incident_pipeline import ingest

def process_start_identity(pid: int) -> str | None:
    try:
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "lstart="], capture_output=True,
            text=True, timeout=2, check=True)
    except (OSError, subprocess.SubprocessError):
        return None
    value = result.stdout.strip()
    return value or None

def same_process(pid: int, expected_start: str) -> bool:
    return bool(expected_start) and process_start_identity(pid) == expected_start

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
    while True:
        observer_alive=same_process(args.observer_pid,args.observer_start)
        worker_alive=same_process(args.worker_pid,args.worker_start)
        if not observer_alive and not observer_reported:
            ingest(args.ledger_db, {'source':source,'cursor':cursor,
                'task_id':args.task_id,'run_id':args.run_id,
                'event_id':args.event_id + ':observer','cause':'observer_lost'})
            cursor += 1; observer_reported=True
        if not worker_alive:
            ingest(args.ledger_db, {'source':source,'cursor':cursor,
                'task_id':args.task_id,'run_id':args.run_id,
                'event_id':args.event_id,'cause':'worker_lost'})
            return 0
        time.sleep(args.interval)

if __name__ == '__main__': raise SystemExit(main())