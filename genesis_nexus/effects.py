"""Write-ahead intents for effects outside the local database.

Only the trusted host may dispatch, once, upon a successful begin. A key
retrieved via inspect is for reconciliation, never permission to dispatch.
Operation names identify logical actions across all assignments and revisions
of one task. The host must reuse the same name even if the payload changes.
"""

from collections.abc import Callable
import json
import uuid

from .core import Error, get, obj


def init(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS effects (
            key TEXT PRIMARY KEY NOT NULL,
            task TEXT NOT NULL REFERENCES tasks(id),
            revision INTEGER NOT NULL,
            epoch INTEGER NOT NULL,
            owner TEXT NOT NULL,
            operation TEXT NOT NULL,
            payload TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('unknown', 'verified', 'void')),
            receipt TEXT,
            version INTEGER NOT NULL DEFAULT 1,
            UNIQUE(task, operation),
            CHECK ((state = 'unknown') = (receipt IS NULL))
        )
    """)


def pending(db, task) -> bool:
    return db.execute(
        "SELECT 1 FROM effects WHERE task=? AND state='unknown' LIMIT 1",
        (task,),
    ).fetchone() is not None


def begin(n, ticket, operation: str, payload: dict) -> str:
    """Commit intent before returning the sole authorization to dispatch."""
    if (type(operation) is not str or not operation or not operation.isprintable()
            or operation != operation.strip()):
        raise Error("Invalid operation name")
    data = obj(payload)
    key = uuid.uuid4().hex
    with n.tx() as db:
        row = n.check(db, ticket)
        task = row["id"]
        if pending(db, task):
            raise Error("Unresolved effect requires reconciliation")
        if db.execute("SELECT 1 FROM effects WHERE task=? AND operation=?",
                      (task, operation)).fetchone():
            raise Error("Operation already recorded, inspect its receipt")
        db.execute("""
            INSERT INTO effects
                (key, task, revision, epoch, owner, operation, payload, state)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'unknown')
        """, (key, task, row["revision"], row["epoch"], row["owner"], operation, data))
        n.event(db, "effect.intent", task, {"key": key, "operation": operation})
    return key


def resolve(n, key: str, receipt: dict, verify: Callable[[str, dict], bool]):
    """Record positive target proof even after cancellation or lease expiry.

    The host supplies a trusted verifier binding the receipt to the key and
    intended effect. Absence, timeout and ambiguous answers never clear a hold.
    Verifier exceptions propagate. Resolution does not resume a task.
    """
    _reconcile(n, key, receipt, verify, "verified")


def void(n, key: str, proof: dict, verify: Callable[[str, dict], bool]):
    """Close an intent without success, saving target proof as its receipt.

    The trusted host must verify that this key never took effect AND can no
    longer take effect, even via a late request. A target-side permanent
    tombstone may provide this guarantee. A negative lookup cannot. Where
    such proof is unavailable, leave the intent unknown. Never reuse a void
    operation name. Neither this method nor resolve grants a new dispatch.
    """
    _reconcile(n, key, proof, verify, "void")


def _reconcile(n, key, receipt, verify, state):
    if type(key) is not str or not key.isascii() or len(key) != 32:
        raise Error("Invalid effect key")
    evidence = obj(receipt)
    with n.tx() as db:
        row = db.execute("SELECT task, state FROM effects WHERE key=?", (key,)).fetchone()
        if not row or row["state"] != "unknown":
            raise Error("No unresolved effect for key")
    if verify(key, json.loads(evidence)) is not True:
        raise Error("Target receipt unverified")
    with n.tx() as db:
        result = db.execute("""
            UPDATE effects SET state=?, receipt=?
            WHERE key=? AND state='unknown'
        """, (state, evidence, key))
        if result.rowcount != 1:
            raise Error("Effect already reconciled")
        n.event(db, f"effect.{state}", row["task"], {"key": key})


def inspect(n, task) -> list[dict]:
    """Return recorded intents and evidence in insertion order."""
    with n.tx() as db:
        get(db, task)
        rows = db.execute("SELECT * FROM effects WHERE task=? ORDER BY rowid",
                          (task,)).fetchall()
    return [dict(row, payload=json.loads(row["payload"]),
                 receipt=json.loads(row["receipt"]) if row["receipt"] else None)
            for row in rows]
