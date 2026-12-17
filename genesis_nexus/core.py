"""Transactional task graph. The trusted host binds identity and authorizes review."""
import hashlib
import json
import math
import re
import secrets
import sqlite3
import time
import uuid
from contextlib import contextmanager
from graphlib import TopologicalSorter, CycleError
from pathlib import Path


class Error(ValueError):
    """Invalid request or denied state transition."""


def require(condition, message):
    if not condition:
        raise Error(message)


def identifier(value):
    require(type(value) is str and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", value),
            "invalid identifier")
    return value


def positive(value):
    require(type(value) is int and 0 < value < 2**63, "expected positive integer")
    return value


def note(value):
    require(type(value) is str and value.strip(), "expected nonempty text")
    return value


def encode(value):
    try:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
        require(json.loads(raw) == value, "lossy JSON")
        return raw
    except (ValueError, TypeError, RecursionError) as exc:
        raise Error("invalid JSON") from exc


def obj(value):
    require(type(value) is dict, "expected object")
    return encode(value)


def get(db, task):
    row = db.execute("SELECT * FROM tasks WHERE id=?", (identifier(task),)).fetchone()
    require(row, "unknown task")
    return row


def pending(db, task):
    from .effects import pending as unresolved
    return unresolved(db, task)


def clear(db, task):
    require(not pending(db, task), "unresolved effect")


def deadline(now, ttl):
    require(type(ttl) in (int, float) and 0 < ttl <= 2**53 and now + ttl > now, "invalid ttl")
    return now + ttl


def validate_ticket(ticket):
    require(type(ticket) is dict and ticket.keys() == {"owner", "task", "epoch", "revision"},
            "invalid ticket")
    identifier(ticket["owner"])
    identifier(ticket["task"])
    positive(ticket["epoch"])
    positive(ticket["revision"])


def validate_task_specs(tasks):
    require(type(tasks) is list and tasks, "expected tasks")
    records = []
    graph = {}
    for spec in tasks:
        require(type(spec) is dict and {"id", "capability", "criteria"} <= spec.keys()
                and not spec.keys() - {"id", "capability", "criteria", "depends", "inputs",
                                       "independent", "max_attempts", "budget"}, "invalid task")
        task = identifier(spec["id"])
        require(task not in graph, "duplicate task")
        deps = spec.get("depends", [])
        independent = spec.get("independent", False)
        require(type(independent) is bool and type(deps) is list, "invalid dependencies")
        require(len({identifier(d) for d in deps}) == len(deps), "duplicate dependency")
        graph[task] = deps
        records.append((task, identifier(spec["capability"]), encode(deps), obj(spec.get("inputs", {})),
                        note(spec["criteria"]), independent, positive(spec.get("max_attempts", 3)),
                        positive(spec.get("budget", 3))))
    try:
        TopologicalSorter(graph).prepare()
    except CycleError as exc:
        raise Error("cycle: " + " -> ".join(exc.args[1])) from exc
    return records


class _Connection(sqlite3.Connection):
    # Earliest deadline of tickets used by this single transaction.
    checked_until = None


class Nexus:
    def __init__(self, path, project, *, clock=time.time):
        from . import mail, effects
        self.path = Path(path).absolute()
        self.project = identifier(project)
        self.clock = clock
        with self._connection() as db:
            db.execute("CREATE TABLE IF NOT EXISTS metadata(project TEXT,version INTEGER,last REAL)")
            db.execute("INSERT INTO metadata SELECT ?,1,NULL WHERE NOT EXISTS(SELECT 1 FROM metadata)",
                       (self.project,))
            self._validate(db)
            db.execute("""CREATE TABLE IF NOT EXISTS participants(
                id TEXT PRIMARY KEY, capabilities TEXT, verified INTEGER, capacity INTEGER,
                available INTEGER DEFAULT 1, availability_reason TEXT DEFAULT '',
                version INTEGER DEFAULT 1)""")
            db.execute("""CREATE TABLE IF NOT EXISTS tasks(
                id TEXT PRIMARY KEY, capability TEXT, depends TEXT, inputs TEXT, criteria TEXT,
                independent INTEGER, max_attempts INTEGER, budget INTEGER, attempts INTEGER DEFAULT 0,
                state TEXT DEFAULT 'pending', revision INTEGER DEFAULT 1, epoch INTEGER DEFAULT 0,
                owner TEXT, expires REAL, result TEXT, reason TEXT DEFAULT '', version INTEGER DEFAULT 1)""")
            db.execute("""CREATE TABLE IF NOT EXISTS events(
                seq INTEGER PRIMARY KEY, kind TEXT, task TEXT, data TEXT, at REAL,
                version INTEGER DEFAULT 1)""")
            mail.init(db)
            effects.init(db)
        with self.tx():  # Validate the startup clock even before the first host action.
            pass

    @contextmanager
    def _connection(self):
        db = sqlite3.connect(self.path, timeout=20, isolation_level=None, factory=_Connection)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        finally:
            db.close()  # An uncommitted transaction rolls back on close.

    def _validate(self, db):
        rows = db.execute("SELECT * FROM metadata").fetchall()
        require(len(rows) == 1 and rows[0]["project"] == self.project and rows[0]["version"] == 1,
                "project or schema mismatch")
        return rows[0]["last"]

    def _sample(self):
        try:
            now = self.clock()
        except Exception:
            return None
        if type(now) in (float, int) and 0 <= now <= 2**53 and math.isfinite(now):
            return now
        return None

    def _observe(self, db, last, now):
        rollback = now is not None and last is not None and now < last
        changed = db.execute("""UPDATE tasks SET expires=NULL WHERE state='running'
                              AND expires IS NOT NULL AND (? OR expires<=?)""",
                             (now is None or rollback, now)).rowcount
        if now is not None:
            db.execute("UPDATE metadata SET last=?", (now,))
        if changed:
            self.event(db, "fence", None, {"count": changed, "rollback": rollback,
                                           "invalid_clock": now is None})

    @contextmanager
    def tx(self):
        """Sample after obtaining the writer lock. Preserve that observation on rejection.

        Ticket-bearing writes are checked again just before commit, including time
        spent inside the host transaction. The final SQLite commit itself is outside
        the sampled interval. Keep external work outside this transaction.
        """
        with self._connection() as db:
            last = self._validate(db)
            start = self._sample()
            self._observe(db, last, start)
            if start is None:
                db.commit()
                raise Error("untrusted clock")
            db.execute("SAVEPOINT host_action")
            try:
                yield db
            except BaseException:
                if db.in_transaction:
                    db.execute("ROLLBACK TO host_action")
                    db.commit()
                raise
            if db.checked_until is not None:
                end = self._sample()
                if end is None or end < start or end >= db.checked_until:
                    db.execute("ROLLBACK TO host_action")
                    self._observe(db, start, end)
                    db.commit()
                    raise Error("untrusted clock" if end is None else "expired ticket")
                db.execute("UPDATE metadata SET last=?", (end,))

    @staticmethod
    def _now(db):
        return db.execute("SELECT last FROM metadata").fetchone()[0]

    def event(self, db, kind, task, data):
        db.execute("INSERT INTO events(kind,task,data,at) VALUES(?,?,?,?)",
                   (kind, task, obj(data), self._now(db)))

    def history(self):
        with self.tx() as db:
            return [dict(row, data=json.loads(row["data"]))
                    for row in db.execute("SELECT * FROM events ORDER BY seq")]

    def register(self, owner, capabilities, *, verified=False, capacity=1):
        identifier(owner)
        require(type(capabilities) is list and type(verified) is bool, "invalid registration")
        for capability in capabilities:
            identifier(capability)
        positive(capacity)
        with self.tx() as db:
            db.execute("""INSERT INTO participants(id,capabilities,verified,capacity) VALUES(?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET capabilities=excluded.capabilities,
                verified=excluded.verified,capacity=excluded.capacity""",
                       (owner, encode(capabilities), verified, capacity))
            self.event(db, "register", None, dict(owner=owner, capabilities=capabilities,
                                                  verified=verified, capacity=capacity))
            # Re-verification enables fresh claims only. Keep invalid leases visible
            # to recovery, including those waiting for effect reconciliation.
            active = db.execute("""SELECT id,epoch,capability FROM tasks WHERE owner=?
                                   AND state='running' AND expires IS NOT NULL""", (owner,)).fetchall()
            for row in active:
                if not verified or row["capability"] not in capabilities:
                    db.execute("UPDATE tasks SET expires=NULL,reason='revoked capability' WHERE id=?",
                               (row["id"],))
                    self.event(db, "revoke", row["id"], dict(owner=owner, epoch=row["epoch"]))

    def plan(self, tasks):
        records = validate_task_specs(tasks)
        with self.tx() as db:
            graph = {r["id"]: json.loads(r["depends"]) for r in db.execute("SELECT * FROM tasks")}
            for spec, record in zip(tasks, records):
                task = record[0]
                require(task not in graph, "duplicate task")
                graph[task] = spec.get("depends", [])
                db.execute("""INSERT INTO tasks(id,capability,depends,inputs,criteria,independent,
                              max_attempts,budget,epoch) VALUES(?,?,?,?,?,?,?,?,?)""",
                           (*record, secrets.randbits(51)))
                self.event(db, "plan", task, spec)
            for task, deps in graph.items():
                for dep in deps:
                    require(dep in graph, f"missing dependency: {task} -> {dep}")

    @staticmethod
    def _deps(db, row):
        return [get(db, name) for name in json.loads(row["depends"])]

    def _deny(self, db, row, participant):
        if not participant or not participant["verified"]:
            return "unverified participant"
        if row["capability"] not in json.loads(participant["capabilities"]):
            return "missing capability"
        owner = participant["id"]
        if not participant["available"]:
            return "unavailable: " + participant["availability_reason"]
        if row["independent"]:
            ancestors, seen = self._deps(db, row), set()
            while ancestors:
                dep = ancestors.pop()
                if dep["owner"] == owner:
                    return "producer cannot perform independent review"
                if dep["id"] not in seen:
                    seen.add(dep["id"])
                    ancestors.extend(self._deps(db, dep))
        count = db.execute("SELECT count(*) FROM tasks WHERE state='running' AND owner=?",
                           (owner,)).fetchone()[0]
        return "capacity exhausted" if count >= participant["capacity"] else ""

    def _blocker(self, db, row):
        if pending(db, row["id"]):
            return "unresolved effect"
        if row["state"] != "pending":
            return row["state"]
        for dep in self._deps(db, row):
            if dep["state"] != "accepted":
                return f"waiting for {dep['id']}"
        return ""

    def ready(self):
        with self.tx() as db:
            return [r["id"] for r in db.execute("SELECT * FROM tasks WHERE state='pending' ORDER BY id")
                    if not self._blocker(db, r)]

    def claim(self, task, owner, ttl=60):
        from .mail import enqueue
        with self.tx() as db:
            row = get(db, task)
            participant = db.execute("SELECT * FROM participants WHERE id=?", (identifier(owner),)).fetchone()
            reason = self._blocker(db, row) or self._deny(db, row, participant)
            require(not reason, reason)
            expires = deadline(self._now(db), ttl)
            ticket = dict(task=task, owner=owner, epoch=row["epoch"] + 1, revision=row["revision"])
            db.execute("""UPDATE tasks SET state='running',owner=?,epoch=epoch+1,attempts=attempts+1,
                          expires=?,reason='' WHERE id=?""", (owner, expires, task))
            self.event(db, "claim", task, dict(ticket, expires=expires))
            enqueue(db, self, ticket, owner, {"kind": "assignment"}, uuid.uuid4().hex)
            return ticket

    def check(self, db, ticket):
        validate_ticket(ticket)
        row = get(db, ticket["task"])
        require(row["state"] == "running" and row["owner"] == ticket["owner"]
                and row["epoch"] == ticket["epoch"]
                and row["revision"] == ticket["revision"], "stale ticket")
        require(row["expires"] is not None and self._now(db) < row["expires"],
                row["reason"] or "expired ticket")
        actor = db.execute("SELECT * FROM participants WHERE id=?", (row["owner"],)).fetchone()
        require(actor and actor["verified"] and row["capability"] in json.loads(actor["capabilities"]),
                "revoked capability")
        if db.checked_until is None or row["expires"] < db.checked_until:
            db.checked_until = row["expires"]
        return row

    def renew(self, ticket, ttl=60):
        with self.tx() as db:
            row = self.check(db, ticket)
            expires = deadline(self._now(db), ttl)
            db.checked_until = min(db.checked_until, expires)
            db.execute("UPDATE tasks SET expires=? WHERE id=?", (expires, row["id"]))
            self.event(db, "renew", row["id"], dict(ticket, expires=expires))

    def _reset(self, db, row, reason, bump=False):
        exhausted = row["attempts"] >= min(row["budget"], row["max_attempts"])
        state = "blocked" if exhausted else "pending"
        db.execute("""UPDATE tasks SET state=?,owner=NULL,expires=NULL,result=NULL,
                   revision=revision+?,reason=? WHERE id=?""", (state, bump, reason, row["id"]))

    def release(self, ticket, reason):
        with self.tx() as db:
            row = self.check(db, ticket)
            clear(db, row["id"])
            self._reset(db, row, note(reason))
            self.event(db, "release", row["id"], dict(ticket, reason=reason))

    def recover(self):
        recovered = []
        with self.tx() as db:
            for row in db.execute("SELECT * FROM tasks WHERE state='running' AND expires IS NULL").fetchall():
                task = row["id"]
                if not pending(db, task):
                    self._reset(db, row, row["reason"] or "lease expired")
                    self.event(db, "recover", task, {"epoch": row["epoch"]})
                    recovered.append(task)
        return recovered

    def finish(self, ticket, result):
        with self.tx() as db:
            row = self.check(db, ticket)
            clear(db, row["id"])
            db.execute("UPDATE tasks SET state='submitted',result=?,expires=NULL WHERE id=?",
                       (obj(result), row["id"]))
            self.event(db, "finish", row["id"], dict(ticket, result=result))

    def review(self, task, revision, accept, reason):
        with self.tx() as db:
            row = get(db, task)
            require(row["state"] == "submitted" and row["revision"] == positive(revision),
                    "stale submission")
            clear(db, task)
            require(type(accept) is bool, "invalid decision")
            if accept:
                db.execute("UPDATE tasks SET state='accepted',reason=? WHERE id=?", (note(reason), task))
            else:
                self._reset(db, row, note(reason), bump=True)
            self.event(db, "review", task, dict(revision=revision, accept=accept, reason=reason))

    def cancel(self, task):
        with self.tx() as db:
            row = get(db, task)
            require(row["state"] not in ("accepted", "cancelled"), "terminal task")
            db.execute("UPDATE tasks SET state='cancelled',expires=NULL,reason='cancelled' WHERE id=?", (task,))
            self.event(db, "cancel", task, {"revision": row["revision"]})

    def change(self, task, inputs):
        with self.tx() as db:
            require(get(db, task)["state"] != "cancelled", "cancelled")
            children = {}
            for row in db.execute("SELECT id,depends FROM tasks"):
                for dep in json.loads(row["depends"]):
                    children.setdefault(dep, []).append(row["id"])
            stack, seen = [task], set()
            while stack:
                name = stack.pop()
                if name in seen:
                    continue
                seen.add(name)
                row = get(db, name)
                clear(db, name)
                if row["state"] != "cancelled":
                    self._reset(db, row, "changed input: " + task, bump=True)
                    self.event(db, "change", name, dict(source=task, revision=row["revision"] + 1))
                stack.extend(children.get(name, []))
            db.execute("UPDATE tasks SET inputs=? WHERE id=?", (obj(inputs), task))

    def set_available(self, owner, available, reason):
        """Trusted host gate for new assignments, e.g. after a provider quota response."""
        require(type(available) is bool, "expected boolean")
        with self.tx() as db:
            changed = db.execute("UPDATE participants SET available=?,availability_reason=? WHERE id=?",
                                 (available, note(reason), identifier(owner))).rowcount
            require(changed, "unknown participant")
            self.event(db, "availability", None, dict(owner=owner, available=available, reason=reason))

    def _status(self, db, row):
        data = dict(row)
        for key in ("depends", "inputs", "result"):
            if row[key] is not None:
                data[key] = json.loads(row[key])
        data["independent"] = bool(row["independent"])
        remaining = min(row["budget"], row["max_attempts"]) - row["attempts"]
        blocker, action, eligible = "", "none", []
        if pending(db, row["id"]):
            blocker, action = "unresolved effect", "reconcile"
        elif row["state"] == "running":
            if row["expires"] is None:
                blocker, action = row["reason"] or "expired ticket", "recover"
            else:
                action = "finish"
        elif row["state"] == "pending":
            blocker = self._blocker(db, row)
            action = "wait"
            if not blocker:
                denied = {}
                for actor in db.execute("SELECT * FROM participants ORDER BY id"):
                    reason = self._deny(db, row, actor)
                    if reason:
                        denied[actor["id"]] = reason
                    else:
                        eligible.append(actor["id"])
                data["unavailable"] = denied
                if eligible:
                    action = "claim"
                else:
                    blocker, action = "no eligible participant", "check availability"
        elif row["state"] == "submitted":
            action = "review"
        elif row["state"] == "blocked":
            blocker = "budget exhausted" if row["attempts"] >= row["budget"] else "attempt limit"
        elif row["state"] == "cancelled":
            blocker = "cancelled"
        return dict(data, remaining=remaining, eligible=eligible, blocker=blocker, next_action=action)

    def status(self, task):
        with self.tx() as db:
            return self._status(db, get(db, task))

    def handoff(self, task):
        """Canonical contract and approved evidence only. Never export lease authority."""
        with self.tx() as db:
            row = get(db, task)
            status = self._status(db, row)
            evidence = {dep["id"]: dict(revision=dep["revision"], result=json.loads(dep["result"]))
                        for dep in self._deps(db, row) if dep["state"] == "accepted"}
            bundle = dict(schema=1, project=self.project, task=task, revision=row["revision"],
                          capability=row["capability"], inputs=status["inputs"], criteria=row["criteria"],
                          dependencies=evidence, unresolved=pending(db, task), next_action=status["next_action"])
            return dict(bundle, digest=hashlib.sha256(encode(bundle).encode()).hexdigest())
