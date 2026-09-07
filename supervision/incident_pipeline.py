"""Persistent supervision incident ledger; delivery stays disarmed until a live kanban_notify_subs row matches.

Production wiring (VooDoo 2026-09-07): ledger tables live in the existing C2
board DB. There is no separate incident DB and no approved_routes allowlist.
Route approval is an active matching row in kanban_notify_subs
(platform, chat_id, delivery_mode). Isolated tests may still pass an explicit
path; production callers use connect_board() / default_board_path().
"""
from __future__ import annotations
import json, sqlite3, sys, time
from pathlib import Path

TTL_NS = 600_000_000_000
DEFAULT_BOARD = "c2"
LEDGER_SCHEMA = """
CREATE TABLE IF NOT EXISTS input_cursors(source TEXT PRIMARY KEY, cursor INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS processed_inputs(source TEXT NOT NULL, cursor INTEGER NOT NULL, task_id TEXT NOT NULL, run_id TEXT NOT NULL, event_id TEXT NOT NULL, cause TEXT NOT NULL, PRIMARY KEY(source,cursor));
CREATE TABLE IF NOT EXISTS incidents(task_id TEXT NOT NULL, run_id TEXT NOT NULL, event_id TEXT NOT NULL, cause TEXT NOT NULL, accepted_ns INTEGER NOT NULL, PRIMARY KEY(task_id,run_id,event_id,cause));
CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, run_id TEXT NOT NULL, event_id TEXT NOT NULL, cause TEXT NOT NULL, occurrence_ns INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending', route TEXT, lease_ns INTEGER, lease_until_ns INTEGER, UNIQUE(task_id,run_id,event_id,cause,occurrence_ns));
CREATE TABLE IF NOT EXISTS receipts(outbox_id INTEGER PRIMARY KEY, acknowledged_ns INTEGER NOT NULL, route TEXT NOT NULL, FOREIGN KEY(outbox_id) REFERENCES outbox(id));
CREATE TABLE IF NOT EXISTS ledger_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1), mode TEXT NOT NULL CHECK(mode IN ('os','test')), test_now_ns INTEGER, last_now_ns INTEGER NOT NULL DEFAULT 0);
INSERT OR IGNORE INTO ledger_clock(singleton,mode,test_now_ns,last_now_ns) VALUES(1,'os',NULL,0);
"""


def default_board_path() -> Path:
    from hermes_cli.kanban_db import kanban_db_path
    return Path(kanban_db_path(board=DEFAULT_BOARD))


def connect(path: str | Path):
    conn = sqlite3.connect(str(path), timeout=120.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=120000")
    conn.executescript(LEDGER_SCHEMA)
    return conn


def db_path_from_conn(conn) -> Path | None:
    """Return the on-disk path for ``conn``'s main database, if any."""
    for row in conn.execute("PRAGMA database_list"):
        name = row[1] if not hasattr(row, "keys") else row["name"]
        file = row[2] if not hasattr(row, "keys") else row["file"]
        if str(name) == "main" and file:
            return Path(file)
    return None


def has_pending_outbox(conn, task_id: str) -> bool:
    names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "outbox" not in names:
        return False
    row = conn.execute(
        "SELECT 1 FROM outbox WHERE task_id=? AND state IN ('pending','leased') LIMIT 1",
        (task_id,),
    ).fetchone()
    return row is not None


def connect_board(board: str = DEFAULT_BOARD):
    from hermes_cli.kanban_db import kanban_db_path
    return connect(kanban_db_path(board=board))


def _ledger_now(conn) -> int:
    row = conn.execute("SELECT mode,test_now_ns,last_now_ns FROM ledger_clock WHERE singleton=1").fetchone()
    observed = int(row["test_now_ns"] if row["mode"] == "test" else time.time_ns())
    now = max(observed, int(row["last_now_ns"]))
    conn.execute("UPDATE ledger_clock SET last_now_ns=? WHERE singleton=1", (now,))
    return now


def set_test_clock(path: str | Path, now_ns: int) -> None:
    with connect(path) as conn:
        conn.execute(
            "UPDATE ledger_clock SET mode='test',test_now_ns=?,last_now_ns=? WHERE singleton=1",
            (int(now_ns), int(now_ns)),
        )


def ingest(path: str | Path, event: dict) -> dict:
    required = ("source", "cursor", "task_id", "run_id", "event_id", "cause")
    if any(k not in event for k in required):
        raise ValueError("complete stable incident identity and cursor required")
    cursor = int(event["cursor"])
    identity = tuple(str(event[k]) for k in ("task_id", "run_id", "event_id", "cause"))
    with connect(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        seen = conn.execute(
            "SELECT task_id,run_id,event_id,cause FROM processed_inputs WHERE source=? AND cursor=?",
            (event["source"], cursor),
        ).fetchone()
        if seen is not None:
            status = "replayed_input" if tuple(seen) == identity else "cursor_conflict"
            conn.rollback()
            return {"status": status, "identity": identity}
        now = _ledger_now(conn)
        row = conn.execute(
            "SELECT accepted_ns FROM incidents WHERE task_id=? AND run_id=? AND event_id=? AND cause=?",
            identity,
        ).fetchone()
        duplicate = row is not None and now < row["accepted_ns"] + TTL_NS
        if not duplicate:
            conn.execute(
                "INSERT INTO incidents(task_id,run_id,event_id,cause,accepted_ns) VALUES(?,?,?,?,?) "
                "ON CONFLICT(task_id,run_id,event_id,cause) DO UPDATE SET accepted_ns=excluded.accepted_ns",
                (*identity, now),
            )
            conn.execute(
                "INSERT INTO outbox(task_id,run_id,event_id,cause,occurrence_ns) VALUES(?,?,?,?,?)",
                (*identity, now),
            )
        conn.execute(
            "INSERT INTO processed_inputs(source,cursor,task_id,run_id,event_id,cause) VALUES(?,?,?,?,?,?)",
            (event["source"], cursor, *identity),
        )
        conn.execute(
            "INSERT INTO input_cursors(source,cursor) VALUES(?,?) "
            "ON CONFLICT(source) DO UPDATE SET cursor=MAX(input_cursors.cursor,excluded.cursor)",
            (event["source"], cursor),
        )
        conn.commit()
        return {"status": "duplicate" if duplicate else "enqueued", "identity": identity}


def _parse_route(route: str) -> tuple[str, str, str]:
    """Canonical production route: ``platform:chat_id[:thread_id]``.

    Delivery mode is not part of the route identity; it is read from the matching
    kanban_notify_subs row so notify vs notify+wake vs wake stays operator-owned.
    """
    parts = [p.strip() for p in str(route or "").split(":")]
    if len(parts) < 2 or not parts[0] or not parts[1]:
        raise PermissionError("delivery DISARMED: route must be platform:chat_id[:thread_id]")
    platform, chat_id = parts[0].lower(), parts[1]
    thread_id = parts[2] if len(parts) > 2 else ""
    return platform, chat_id, thread_id


def _matching_notify_sub(conn, *, task_id: str, route: str) -> dict | None:
    """Live kanban_notify_subs row is the production route-approval answer.

    No approved_routes table. A missing table (isolated tests) fail-closes.
    """
    names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "kanban_notify_subs" not in names:
        return None
    platform, chat_id, thread_id = _parse_route(route)
    row = conn.execute(
        "SELECT platform, chat_id, thread_id, delivery_mode FROM kanban_notify_subs "
        "WHERE task_id=? AND LOWER(platform)=LOWER(?) AND chat_id=? AND thread_id=? "
        "LIMIT 1",
        (task_id, platform, chat_id, thread_id),
    ).fetchone()
    return dict(row) if row is not None else None


def claim_delivery(
    path: str | Path,
    *,
    route: str | None,
    approved: bool = False,
    lease_duration_ns: int = 30_000_000_000,
    task_id: str | None = None,
):
    if not approved or not route:
        raise PermissionError("delivery DISARMED: exact approved route required")
    with connect(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = _ledger_now(conn)
        conn.execute(
            "UPDATE outbox SET state='pending',route=NULL,lease_ns=NULL,lease_until_ns=NULL "
            "WHERE state='leased' AND lease_until_ns<=?",
            (now,),
        )
        if task_id:
            row = conn.execute(
                "SELECT * FROM outbox WHERE state='pending' AND task_id=? ORDER BY id LIMIT 1",
                (task_id,),
            ).fetchone()
        else:
            row = conn.execute("SELECT * FROM outbox WHERE state='pending' ORDER BY id LIMIT 1").fetchone()
        if row is None:
            conn.commit()
            return None
        if _matching_notify_sub(conn, task_id=row["task_id"], route=route) is None:
            conn.rollback()
            raise PermissionError("delivery DISARMED: no matching kanban_notify_subs row for route")
        conn.execute(
            "UPDATE outbox SET state='leased',route=?,lease_ns=?,lease_until_ns=? WHERE id=? AND state='pending'",
            (route, now, now + lease_duration_ns, row["id"]),
        )
        conn.commit()
        return dict(conn.execute("SELECT * FROM outbox WHERE id=?", (row["id"],)).fetchone())


def acknowledge_delivery(path: str | Path, *, outbox_id: int, route: str, approved: bool = False) -> None:
    if not approved or not route:
        raise PermissionError("delivery DISARMED: exact approved route required")
    with connect(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = _ledger_now(conn)
        row = conn.execute("SELECT state,route,task_id FROM outbox WHERE id=?", (outbox_id,)).fetchone()
        if row is None or row["state"] != "leased" or row["route"] != route:
            raise ValueError("matching active lease required")
        if _matching_notify_sub(conn, task_id=row["task_id"], route=route) is None:
            conn.rollback()
            raise PermissionError("delivery DISARMED: no matching kanban_notify_subs row for route")
        conn.execute("INSERT INTO receipts(outbox_id,acknowledged_ns,route) VALUES(?,?,?)", (outbox_id, now, route))
        conn.execute("UPDATE outbox SET state='acknowledged' WHERE id=?", (outbox_id,))
        conn.commit()


def inspect(path: str | Path):
    with connect(path) as conn:
        return {
            "cursors": [dict(r) for r in conn.execute("SELECT * FROM input_cursors ORDER BY source")],
            "inputs": [dict(r) for r in conn.execute("SELECT * FROM processed_inputs ORDER BY source,cursor")],
            "outbox": [dict(r) for r in conn.execute("SELECT * FROM outbox ORDER BY id")],
            "receipts": [dict(r) for r in conn.execute("SELECT * FROM receipts ORDER BY outbox_id")],
        }


if __name__ == "__main__":
    command, path = sys.argv[1:3]
    if command == "ingest":
        print(json.dumps(ingest(path, json.loads(sys.argv[3]))))
    elif command == "inspect":
        print(json.dumps(inspect(path)))
    elif command == "set-test-clock":
        set_test_clock(path, int(sys.argv[3]))
    else:
        raise SystemExit("unknown command")
