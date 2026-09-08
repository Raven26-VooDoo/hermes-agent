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
# outbox.state/route/lease_* stay as informational, best-effort bookkeeping
# only ("has at least one route ever delivered this") -- NOT the delivery
# gate. A task can have more than one live kanban_notify_subs row (e.g. both
# Telegram and Slack watching the same task), and each one must independently
# receive every incident. outbox_deliveries is the real per-route gate: a
# route can claim/ack a given outbox row exactly once, regardless of what any
# OTHER route has already done with that same row. Without this, once any one
# subscriber acknowledged an incident the row left 'pending' globally and
# every other live subscriber silently never saw it (found by independent
# review 2026-09-07, reproduced empirically).
LEDGER_SCHEMA = """
CREATE TABLE IF NOT EXISTS input_cursors(source TEXT PRIMARY KEY, cursor INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS processed_inputs(source TEXT NOT NULL, cursor INTEGER NOT NULL, task_id TEXT NOT NULL, run_id TEXT NOT NULL, event_id TEXT NOT NULL, cause TEXT NOT NULL, PRIMARY KEY(source,cursor));
CREATE TABLE IF NOT EXISTS incidents(task_id TEXT NOT NULL, run_id TEXT NOT NULL, event_id TEXT NOT NULL, cause TEXT NOT NULL, accepted_ns INTEGER NOT NULL, PRIMARY KEY(task_id,run_id,event_id,cause));
CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, run_id TEXT NOT NULL, event_id TEXT NOT NULL, cause TEXT NOT NULL, occurrence_ns INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending', route TEXT, lease_ns INTEGER, lease_until_ns INTEGER, UNIQUE(task_id,run_id,event_id,cause,occurrence_ns));
CREATE TABLE IF NOT EXISTS outbox_deliveries(outbox_id INTEGER NOT NULL, route TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'leased', lease_ns INTEGER NOT NULL, lease_until_ns INTEGER NOT NULL, acknowledged_ns INTEGER, PRIMARY KEY(outbox_id,route), FOREIGN KEY(outbox_id) REFERENCES outbox(id));
CREATE TABLE IF NOT EXISTS receipts(outbox_id INTEGER NOT NULL, route TEXT NOT NULL, acknowledged_ns INTEGER NOT NULL, PRIMARY KEY(outbox_id,route), FOREIGN KEY(outbox_id) REFERENCES outbox(id));
CREATE TABLE IF NOT EXISTS ledger_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1), mode TEXT NOT NULL CHECK(mode IN ('os','test')), test_now_ns INTEGER, last_now_ns INTEGER NOT NULL DEFAULT 0);
INSERT OR IGNORE INTO ledger_clock(singleton,mode,test_now_ns,last_now_ns) VALUES(1,'os',NULL,0);
"""


def default_board_path() -> Path:
    from hermes_cli.kanban_db import kanban_db_path
    return Path(kanban_db_path(board=DEFAULT_BOARD))


def _migrate_receipts_schema(conn: sqlite3.Connection) -> None:
    """Upgrade a ``receipts`` table created before the multi-subscriber
    redesign (single-column PK on ``outbox_id`` alone) to the current
    ``(outbox_id, route)`` composite key.

    ``CREATE TABLE IF NOT EXISTS`` never alters an existing table, so any
    database whose ``receipts`` table was created before this schema
    changed stays stuck on the old shape forever. Confirmed live in
    production, not just theoretically: a real kanban.db already had this
    exact stale single-PK table from before the redesign, and the first
    genuine crash notification's ``acknowledge_delivery()`` call failed
    outright with "ON CONFLICT clause does not match any PRIMARY KEY or
    UNIQUE constraint" -- the notification was claimed but could never be
    acknowledged, so it kept re-leasing and re-failing indefinitely. No
    test suite catches this: every test starts from a fresh database that
    always gets the current schema from scratch.
    """
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='receipts'"
    ).fetchone()
    if row is None or not row[0]:
        return  # doesn't exist yet -- the schema script below creates it correctly
    # Use SQLite's own schema introspection (PRAGMA table_info's pk column:
    # 0 = not part of the primary key, else its 1-based position within a
    # composite key) rather than string-matching the raw CREATE TABLE SQL --
    # a naive text search for "PRIMARY KEY(outbox_id,route)" against
    # whitespace-stripped SQL still silently fails to match SQLite's own
    # "PRIMARY KEY (outbox_id, route)" formatting (an internal space this
    # exact check itself got wrong the first time it was written), which
    # would make this "already current" fast path never actually take,
    # silently re-running the full migration on every single connection
    # forever instead of just once.
    pk_columns = {
        table_row[1]: table_row[5]
        for table_row in conn.execute("PRAGMA table_info(receipts)")
        if table_row[5]  # pk > 0
    }
    if pk_columns == {"outbox_id": 1, "route": 2}:
        return  # already current
    # The explicit column list below only ever copies outbox_id/route/
    # acknowledged_ns -- if the real old table ever accreted an extra
    # column holding real data (this table already drifted undetected once
    # before), that data would otherwise be silently dropped on DROP TABLE
    # with no error (found by independent review). Fail loud instead: this
    # table has never had more than these three columns in its whole git
    # history, so an unexpected fourth is a signal something else changed
    # it and a human needs to look, not something safe to guess past.
    old_columns = {table_row[1] for table_row in conn.execute("PRAGMA table_info(receipts)")}
    unexpected = old_columns - {"outbox_id", "route", "acknowledged_ns"}
    if unexpected:
        raise RuntimeError(
            f"receipts table has unexpected column(s) {sorted(unexpected)!r} beyond "
            "outbox_id/route/acknowledged_ns -- refusing to migrate and silently drop data"
        )
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "CREATE TABLE receipts_migrated("
            "outbox_id INTEGER NOT NULL, route TEXT NOT NULL, acknowledged_ns INTEGER NOT NULL,"
            " PRIMARY KEY(outbox_id,route), FOREIGN KEY(outbox_id) REFERENCES outbox(id))"
        )
        # The old schema had no route-independent identity at all (one row
        # per outbox_id, period) -- whatever route it recorded is preserved
        # as-is; it just stops being treated as "every subscriber's" receipt.
        conn.execute(
            "INSERT INTO receipts_migrated(outbox_id,route,acknowledged_ns) "
            "SELECT outbox_id,route,acknowledged_ns FROM receipts"
        )
        conn.execute("DROP TABLE receipts")
        conn.execute("ALTER TABLE receipts_migrated RENAME TO receipts")
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def connect(path: str | Path):
    conn = sqlite3.connect(str(path), timeout=120.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=120000")
    conn.executescript(LEDGER_SCHEMA)
    _migrate_receipts_schema(conn)
    return conn


def db_path_from_conn(conn) -> Path | None:
    """Return the on-disk path for ``conn``'s main database, if any."""
    for row in conn.execute("PRAGMA database_list"):
        name = row[1] if not hasattr(row, "keys") else row["name"]
        file = row[2] if not hasattr(row, "keys") else row["file"]
        if str(name) == "main" and file:
            return Path(file)
    return None


def has_pending_outbox(conn, task_id: str, *, route: str | None = None) -> bool:
    """Whether this task has an outbox row not yet delivered.

    With ``route`` given: scoped to that specific subscriber (an outbox row
    another route already fully acknowledged still counts as pending here,
    since this route hasn't delivered it yet -- the per-route fan-out gate).
    Without ``route``: any row not yet acknowledged by anyone at all
    (legacy/global check, used only where no specific subscriber is known).
    """
    names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "outbox" not in names:
        return False
    if route:
        if "outbox_deliveries" not in names:
            return False
        # A delivery row merely EXISTING doesn't mean this route ever
        # actually got the notification -- a claim whose acknowledge never
        # completed (crash, exception, or the exact live schema-mismatch
        # bug this was found alongside) leaves a permanently 'leased' row
        # behind. The bare NOT EXISTS this used to be treated that stuck
        # row as "already handled" forever, so this outer visibility gate
        # silently stopped considering the subscription for redelivery on
        # every future tick -- even after whatever originally broke the
        # acknowledge was fixed, since this gate runs upstream of the code
        # path that would have self-healed it (claim_delivery's own
        # expired-lease reclaim). Only an acknowledged row, or a lease
        # that hasn't expired yet (genuinely still in flight), now counts
        # as "handled".
        now = _ledger_now_readonly(conn)
        row = conn.execute(
            "SELECT 1 FROM outbox o WHERE o.task_id=? AND NOT EXISTS ("
            "SELECT 1 FROM outbox_deliveries d WHERE d.outbox_id=o.id AND d.route=? "
            "AND (d.state='acknowledged' OR d.lease_until_ns>?)) LIMIT 1",
            (task_id, route, now),
        ).fetchone()
        return row is not None
    row = conn.execute(
        "SELECT 1 FROM outbox WHERE task_id=? AND state IN ('pending','leased') LIMIT 1",
        (task_id,),
    ).fetchone()
    return row is not None


def connect_board(board: str = DEFAULT_BOARD):
    from hermes_cli.kanban_db import kanban_db_path
    return connect(kanban_db_path(board=board))


def _ledger_now_readonly(conn) -> int:
    """Same clock value ``_ledger_now`` would return, without advancing it --
    for callers (like ``has_pending_outbox``) that only need to compare
    against a lease deadline and must stay side-effect-free."""
    row = conn.execute("SELECT mode,test_now_ns,last_now_ns FROM ledger_clock WHERE singleton=1").fetchone()
    observed = int(row["test_now_ns"] if row["mode"] == "test" else time.time_ns())
    return max(observed, int(row["last_now_ns"]))


def _ledger_now(conn) -> int:
    now = _ledger_now_readonly(conn)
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


def encode_route_part(value: str) -> str:
    """Escape a single route component so ``:`` inside it can never be mistaken
    for the field separator (e.g. a Matrix room id like ``!abc:matrix.org``
    legitimately contains a colon). Round-trips exactly with ``_split_route``."""
    return str(value).replace("\\", "\\\\").replace(":", "\\:")


def _split_route(route: str) -> list[str]:
    """Split on UNESCAPED ``:`` only, then unescape each resulting part."""
    parts: list[str] = []
    current: list[str] = []
    i = 0
    text = str(route or "")
    while i < len(text):
        ch = text[i]
        if ch == "\\" and i + 1 < len(text):
            current.append(text[i + 1])
            i += 2
        elif ch == ":":
            parts.append("".join(current))
            current = []
            i += 1
        else:
            current.append(ch)
            i += 1
    parts.append("".join(current))
    return parts


def _parse_route(route: str) -> tuple[str, str, str]:
    """Canonical production route: ``platform:chat_id[:thread_id]``, each
    component escaped via ``encode_route_part``.

    Delivery mode is not part of the route identity; it is read from the matching
    kanban_notify_subs row so notify vs notify+wake vs wake stays operator-owned.

    A naive ``str.split(':')`` here was ambiguous for any chat/thread id that
    itself legitimately contains a colon (Matrix room ids: ``!abc:server``) --
    it silently misrouted (dropped) that platform's own incidents, and could
    make a just-deleted subscription's route string collide with a different,
    unrelated live subscription's row (found by independent review
    2026-09-07). Splitting on unescaped colons only, with each component
    escaped by the builder (``route_for_sub``), removes the ambiguity.
    """
    parts = [p.strip() for p in _split_route(route)]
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


def route_is_approved(path: str | Path, *, task_id: str, route: str) -> bool:
    """Public, read-only, right-now liveness check for one exact route/task.

    Meant to be called again immediately before the actual send -- claim-time
    and ack-time checks alone leave a window where the real network send
    happens using a subscription that was revoked in between (found by
    independent review 2026-09-07). This doesn't close that window to zero
    (the check and the send are still two separate steps), but it shrinks it
    from "the whole claim-to-ack duration" to "one DB read immediately before
    the send," which is the practical fix without holding a lock across a
    network call.
    """
    with connect(path) as conn:
        return _matching_notify_sub(conn, task_id=task_id, route=route) is not None


def claim_delivery(
    path: str | Path,
    *,
    route: str | None,
    approved: bool = False,
    lease_duration_ns: int = 30_000_000_000,
    task_id: str | None = None,
):
    """Claim the next outbox row THIS route has not yet delivered.

    Per-route gate: a row already acknowledged (or leased) by a DIFFERENT
    route is still claimable here. Only this route's own outbox_deliveries
    row decides whether it has already handled a given outbox id.
    """
    if not approved or not route:
        raise PermissionError("delivery DISARMED: exact approved route required")
    with connect(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = _ledger_now(conn)
        # Reclaim this route's own expired leases so a crashed/killed notifier
        # doesn't strand its claim forever.
        conn.execute(
            "DELETE FROM outbox_deliveries WHERE route=? AND state='leased' AND lease_until_ns<=?",
            (route, now),
        )
        params: list = [route]
        query = (
            "SELECT o.* FROM outbox o WHERE NOT EXISTS ("
            "SELECT 1 FROM outbox_deliveries d WHERE d.outbox_id=o.id AND d.route=?)"
        )
        if task_id:
            query += " AND o.task_id=?"
            params.append(task_id)
        query += " ORDER BY o.id LIMIT 1"
        row = conn.execute(query, params).fetchone()
        if row is None:
            conn.commit()
            return None
        if _matching_notify_sub(conn, task_id=row["task_id"], route=route) is None:
            conn.rollback()
            raise PermissionError("delivery DISARMED: no matching kanban_notify_subs row for route")
        conn.execute(
            "INSERT INTO outbox_deliveries(outbox_id,route,state,lease_ns,lease_until_ns) "
            "VALUES(?,?,'leased',?,?)",
            (row["id"], route, now, now + lease_duration_ns),
        )
        # Best-effort legacy bookkeeping only -- never gates claim/ack.
        conn.execute(
            "UPDATE outbox SET state='leased',route=?,lease_ns=?,lease_until_ns=? "
            "WHERE id=? AND state!='acknowledged'",
            (route, now, now + lease_duration_ns, row["id"]),
        )
        conn.commit()
        return dict(conn.execute("SELECT * FROM outbox WHERE id=?", (row["id"],)).fetchone())


def acknowledge_delivery(path: str | Path, *, outbox_id: int, route: str, approved: bool = False) -> None:
    """Acknowledge THIS route's delivery of one outbox row.

    Independent of every other route's delivery state for the same row --
    each live subscriber must get its own receipt.
    """
    if not approved or not route:
        raise PermissionError("delivery DISARMED: exact approved route required")
    with connect(path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        now = _ledger_now(conn)
        delivery = conn.execute(
            "SELECT state, lease_until_ns FROM outbox_deliveries WHERE outbox_id=? AND route=?",
            (outbox_id, route),
        ).fetchone()
        if delivery is None or delivery["state"] != "leased" or delivery["lease_until_ns"] <= now:
            raise ValueError("matching active lease required")
        outbox_row = conn.execute("SELECT task_id FROM outbox WHERE id=?", (outbox_id,)).fetchone()
        if outbox_row is None:
            raise ValueError("outbox row missing")
        if _matching_notify_sub(conn, task_id=outbox_row["task_id"], route=route) is None:
            conn.rollback()
            raise PermissionError("delivery DISARMED: no matching kanban_notify_subs row for route")
        conn.execute(
            "UPDATE outbox_deliveries SET state='acknowledged',acknowledged_ns=? WHERE outbox_id=? AND route=?",
            (now, outbox_id, route),
        )
        conn.execute(
            "INSERT INTO receipts(outbox_id,route,acknowledged_ns) VALUES(?,?,?) "
            "ON CONFLICT(outbox_id,route) DO UPDATE SET acknowledged_ns=excluded.acknowledged_ns",
            (outbox_id, route, now),
        )
        # Sticky best-effort legacy flag: once anyone has acknowledged, leave
        # it 'acknowledged' rather than flipping back on a later route's claim.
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
