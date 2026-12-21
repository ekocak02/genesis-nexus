"""Informational ledger reads for trusted hosts, without clock observation.

Open an existing ledger with open_readonly, then validate its project and
read within that snapshot. The query functions can also read a caller's
existing write transaction. JSON fields retain their stored text so hosts
can verify the original contract and evidence with their own policy.
"""
from contextlib import closing, contextmanager
import os
from pathlib import Path
import sqlite3
import stat

from .core import Error, identifier, positive


OPEN_STATES = frozenset({"pending", "running", "submitted", "blocked"})
ALL_STATES = OPEN_STATES | {"accepted", "cancelled"}


class ProjectMismatch(Error):
    """The ledger does not have exactly the requested project."""


@contextmanager
def open_readonly(path):
    """Open a canonical, existing rollback-mode file without sidecar recovery."""
    path = Path(path)
    if path.resolve(strict=True) != path:
        raise ValueError("A canonical path is required")
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("Not an ordinary file")
    with path.open("rb") as file:
        header = file.read(20)
    if header.startswith(b"SQLite format 3\x00") and 2 in header[18:20]:
        raise ValueError("WAL database unsupported")
    for suffix in ("-wal", "-shm", "-journal"):
        # A journal may require recovery. Leave even a hot journal untouched.
        if os.path.lexists(str(path) + suffix):
            raise ValueError("Database sidecar present")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1,
                                 isolation_level=None)) as db:
        db.execute("PRAGMA trusted_schema = OFF")
        db.execute("PRAGMA query_only = ON")
        db.execute("BEGIN")
        yield db


def validate_project(db, project):
    metadata = db.execute("SELECT project,version FROM metadata").fetchall()
    if len(metadata) != 1 or metadata[0][0] != project:
        raise ProjectMismatch("NEXUS project mismatch")
    if metadata[0][1] != 1:
        raise ValueError("Unsupported NEXUS schema")


def open_tasks(db, project):
    """Return (id, state, revision) in ID order, validating even closed tasks."""
    validate_project(db, project)
    rows = db.execute("SELECT id,state,revision FROM tasks ORDER BY id").fetchall()
    seen = set()
    for task_id, state, revision in rows:
        try:
            identifier(task_id)
            positive(revision)
        except Error:
            raise ValueError("Invalid NEXUS task") from None
        if task_id in seen or state not in ALL_STATES:
            raise ValueError("Invalid NEXUS task")
        seen.add(task_id)
    return [tuple(row) for row in rows if row[1] in OPEN_STATES]


def task_contract(db, task_id, *, capability, inputs_limit, criteria_limit):
    """Return bounded text contract (state, revision, inputs, criteria), or None."""
    row = db.execute("""SELECT state,revision,inputs,criteria FROM tasks
                        WHERE id=? AND capability=? AND typeof(inputs)='text'
                        AND (state!='pending' OR (owner IS NULL AND expires IS NULL AND result IS NULL))
                        AND length(CAST(inputs AS BLOB))<=? AND typeof(criteria)='text'
                        AND length(CAST(criteria AS BLOB))<=?""",
                     (task_id, capability, inputs_limit, criteria_limit)).fetchone()
    return tuple(row) if row is not None else None


def task(db, task_id, *, capability):
    """Return stored task fields for the requested capability, or None."""
    cursor = db.execute("SELECT * FROM tasks WHERE id=? AND capability=?", (task_id, capability))
    cursor.row_factory = sqlite3.Row
    row = cursor.fetchone()
    return dict(row) if row is not None else None


def event_data(db, task_id, kind, *, limit):
    """Return up to limit stored event payloads, in sequence order."""
    return [row[0] for row in db.execute(
        "SELECT data FROM events WHERE task=? AND kind=? ORDER BY seq LIMIT ?",
        (task_id, kind, limit))]


def latest_event(db, task_id, kind, *, max_bytes):
    """Return sequence and payload of the latest event, with oversized data set to None."""
    cursor = db.execute(
        "SELECT seq, CASE WHEN length(CAST(data AS BLOB)) <= ? THEN data END AS data "
        "FROM events WHERE task=? AND kind=? ORDER BY seq DESC LIMIT 1",
        (max_bytes, task_id, kind))
    cursor.row_factory = sqlite3.Row
    row = cursor.fetchone()
    return dict(row) if row is not None else None


def effects_to_recover(db, operation, cleaned_kind, published_receipt):
    """Return unknown effects and verified publications without a cleanup acknowledgement.

    Events of cleaned_kind must store the compact JSON object {"key":"<effect key>"}.
    The cleanup payload and published_receipt are matched by exact stored JSON text.
    """
    cursor = db.execute("""SELECT e.task,e.key,e.payload,e.state,e.revision,e.epoch,e.owner
        FROM effects e LEFT JOIN events cleaned
            ON cleaned.kind=? AND cleaned.task=e.task AND cleaned.data=json_object('key',e.key)
        WHERE e.operation=? AND (e.state='unknown' OR
            (e.state='verified' AND e.receipt=? AND cleaned.seq IS NULL))""",
        (cleaned_kind, operation, published_receipt))
    cursor.row_factory = sqlite3.Row
    return [dict(row) for row in cursor]


def invalidated_tasks(db, capability, event_kind):
    """Find blocked tasks whose revision follows the latest invalidation event.

    Events of event_kind must have a JSON integer field "revision" containing
    the invalidated revision, e.g. {"revision": 1} for a task now at revision 2.
    """
    return {row[0] for row in db.execute("""
        SELECT t.id FROM tasks t
        JOIN (SELECT task, MAX(seq) AS seq FROM events WHERE kind=? GROUP BY task) latest
            ON latest.task=t.id
        JOIN events e ON e.seq=latest.seq
        WHERE t.capability=? AND t.state='blocked'
            AND t.revision=json_extract(e.data, '$.revision')+1
    """, (event_kind, capability))}


def effect(db, task_id, operation):
    """Return an effect's state and stored receipt, or None."""
    cursor = db.execute("SELECT state,receipt FROM effects WHERE task=? AND operation=?",
                        (task_id, operation))
    cursor.row_factory = sqlite3.Row
    row = cursor.fetchone()
    return dict(row) if row is not None else None
