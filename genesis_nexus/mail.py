"""Durable task-scoped messages for participants bound by the trusted host."""

import json

from .core import Error, identifier, obj, require


_MESSAGES = """
    SELECT outbox.*, inbox.mid IS NOT NULL AS delivered, coalesce(inbox.consumed, 0) AS consumed
    FROM mail_outbox AS outbox LEFT JOIN mail_inbox AS inbox USING (mid)
"""


def init(db):
    db.execute("""CREATE TABLE IF NOT EXISTS mail_outbox (
        mid TEXT PRIMARY KEY NOT NULL,
        task TEXT NOT NULL REFERENCES tasks(id),
        owner TEXT NOT NULL REFERENCES participants(id),
        epoch INTEGER NOT NULL,
        revision INTEGER NOT NULL,
        recipient TEXT NOT NULL REFERENCES participants(id),
        payload TEXT NOT NULL,
        reply_to TEXT REFERENCES mail_outbox(mid),
        acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged IN (0, 1)),
        version INTEGER NOT NULL DEFAULT 1
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS mail_inbox (
        mid TEXT PRIMARY KEY NOT NULL REFERENCES mail_outbox(mid),
        consumed INTEGER NOT NULL DEFAULT 0 CHECK (consumed IN (0, 1)),
        version INTEGER NOT NULL DEFAULT 1
    )""")
    db.execute("CREATE INDEX IF NOT EXISTS mail_recipient ON mail_outbox (recipient)")


def _lookup(db, mid):
    return db.execute(_MESSAGES + " WHERE outbox.mid=?", (mid,)).fetchone()


def _participant(db, recipient):
    require(db.execute("SELECT 1 FROM participants WHERE id=?", (identifier(recipient),)).fetchone(),
            "unknown recipient")


def _ticket(row):
    return {key: row[key] for key in ("task", "owner", "epoch", "revision")}


def _envelope(n, row):
    return dict(_ticket(row), project=n.project, mid=row["mid"], recipient=row["recipient"],
                reply_to=row["reply_to"], delivered=bool(row["delivered"]),
                acknowledged=bool(row["acknowledged"]), consumed=bool(row["consumed"]))


def _check_live(n, db, row):
    while True:
        n.check(db, _ticket(row))
        if row["reply_to"] is None:
            return
        row = _lookup(db, row["reply_to"])
        require(row, "unknown original message")


def _for_recipient(db, recipient, mid):
    _participant(db, recipient)
    row = _lookup(db, identifier(mid))
    require(row and row["recipient"] == recipient, "message unavailable for recipient")
    return row


def enqueue(db, n, ticket, recipient, payload, mid):
    """Write the outbox entry inside the caller's task transaction."""
    n.check(db, ticket)
    _participant(db, recipient)
    content = obj(payload)
    identifier(mid)
    existing = _lookup(db, mid)
    if existing:
        require(_ticket(existing) == ticket and existing["recipient"] == recipient
                and existing["payload"] == content, "message id conflict")
        _check_live(n, db, existing)
        return mid

    reply_to = None
    if "reply_to" in payload:
        reply_to = identifier(payload["reply_to"])
        original = _lookup(db, reply_to)
        require(original and original["delivered"] and original["owner"] == recipient
                and original["recipient"] == ticket["owner"], "invalid reply target")
        _check_live(n, db, original)
    db.execute("""INSERT INTO mail_outbox(mid,task,owner,epoch,revision,recipient,payload,reply_to)
                  VALUES(:mid,:task,:owner,:epoch,:revision,:recipient,:payload,:reply_to)""",
               dict(ticket, mid=mid, recipient=recipient, payload=content, reply_to=reply_to))
    n.event(db, "message_queued", ticket["task"], _envelope(n, _lookup(db, mid)))
    return mid


def send(n, ticket, recipient, payload, mid):
    """Queue a JSON object under a project-unique ID, optionally with a reply_to ID."""
    with n.tx() as db:
        return enqueue(db, n, ticket, recipient, payload, mid)


def _acknowledge(n, db, envelope):
    require(envelope["delivered"], "message has not been delivered")
    if not envelope["acknowledged"]:
        db.execute("UPDATE mail_outbox SET acknowledged=1 WHERE mid=?", (envelope["mid"],))
        envelope["acknowledged"] = True
        n.event(db, "message_acknowledged", envelope["task"], envelope)
    return envelope


def _pump(n, recipient, *, ack):
    with n.tx() as db:
        _participant(db, recipient)
        rows = db.execute(_MESSAGES + """
            WHERE outbox.recipient=? AND (outbox.acknowledged=0 OR (? AND inbox.consumed=0))
            ORDER BY outbox.rowid
        """, (recipient, ack)).fetchall()
        envelopes = []
        for row in rows:
            try:
                _check_live(n, db, row)
            except Error:
                continue
            envelope = _envelope(n, row)
            if not envelope["delivered"]:
                db.execute("INSERT INTO mail_inbox(mid) VALUES(?)", (row["mid"],))
                envelope["delivered"] = True
                n.event(db, "message_delivered", row["task"], envelope)
            if ack:
                _acknowledge(n, db, envelope)
            envelopes.append(envelope)
        return envelopes


def deliver(n, recipient):
    """Commit inbox receipts and return metadata for all unacknowledged live messages."""
    return _pump(n, recipient, ack=False)


def acknowledge(n, recipient, mid):
    """Record a sender ACK for an existing durable receipt."""
    with n.tx() as db:
        row = _for_recipient(db, recipient, mid)
        _check_live(n, db, row)
        return _acknowledge(n, db, _envelope(n, row))


def drain(n, recipient):
    """Commit delivery and ACKs, and rediscover live inbox entries until consumed."""
    return _pump(n, recipient, ack=True)


def consume(n, recipient, mid):
    """Commit at-most-once consumption and return the inbox payload."""
    with n.tx() as db:
        return consume_in_transaction(db, n, recipient, mid)


def consume_in_transaction(db, n, recipient, mid):
    """Consume inside the trusted host's n.tx() block for an atomic local DB effect."""
    require(db.in_transaction, "consumption requires an active transaction")
    row = _for_recipient(db, recipient, mid)
    _check_live(n, db, row)
    require(row["delivered"] and not row["consumed"], "message is not consumable")
    payload = json.loads(row["payload"])
    db.execute("UPDATE mail_inbox SET consumed=1 WHERE mid=?", (mid,))
    envelope = _envelope(n, row)
    envelope["consumed"] = True
    n.event(db, "message_consumed", row["task"], envelope)
    return payload


def status(n, mid):
    """Inspect the durable envelope and independent delivery, ACK and consumption flags."""
    with n.tx() as db:
        row = _lookup(db, identifier(mid))
        require(row, "unknown message")
        return _envelope(n, row)
