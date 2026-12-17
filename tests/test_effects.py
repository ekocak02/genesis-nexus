"""Crash/reopen checks against a distinct, deliberately non-idempotent target."""

from contextlib import closing, contextmanager
import multiprocessing
import os
from pathlib import Path
import signal
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from genesis_nexus import effects
from genesis_nexus.core import Nexus, Error


@contextmanager
def _target_db(path):
    with closing(sqlite3.connect(path)) as db, db:
        yield db


def _crash(path, target, ticket, phase):
    def cut(point):
        if phase == point:
            os.kill(os.getpid(), signal.SIGKILL)

    n = Nexus(path, "demo")
    event = n.event

    def crash_on_event(db, kind, task, data):
        event(db, kind, task, data)
        cut(kind)

    n.event = crash_on_event
    cut("before intent")
    key = effects.begin(n, ticket, "publish", {"amount": 42})
    cut("before target")
    with _target_db(target) as connection:
        connection.execute("INSERT INTO deliveries VALUES (?, 42)", (key,))
        cut("during target")
    cut("after target")

    def verify(k, receipt):
        valid = _confirmed(target, k, receipt)
        cut("after verification")
        return valid

    effects.resolve(n, key, {"amount": 42}, verify)
    cut("after resolution")


def _confirmed(target, key, receipt):
    with _target_db(target) as connection:
        rows = connection.execute("SELECT key, amount FROM deliveries").fetchall()
    return rows == [(key, receipt["amount"])]


class EffectsTest(unittest.TestCase):
    def prepare(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name) / "nexus.db")
        self.target = str(Path(directory.name) / "remote.db")
        with _target_db(self.target) as remote:
            remote.execute("CREATE TABLE deliveries(key TEXT, amount INTEGER)")
        self.n = Nexus(self.path, "demo")
        self.n.register("agent", ["publish"], verified=True)
        self.n.plan([dict(id="job", capability="publish", criteria="Check delivery")])
        self.ticket = self.n.claim("job", "agent")

    def test_crash_boundaries(self):
        for phase, count, state in (
            ("before intent", 0, None),
            ("effect.intent", 0, None),
            ("before target", 0, "unknown"),
            ("during target", 0, "unknown"),
            ("after target", 1, "unknown"),
            ("after verification", 1, "unknown"),
            ("effect.verified", 1, "unknown"),
            ("after resolution", 1, "verified"),
        ):
            with self.subTest(phase=phase, deliveries=count, state=state):
                self.prepare()
                child = multiprocessing.get_context("spawn").Process(
                    target=_crash, args=(self.path, self.target, self.ticket, phase))
                child.start()
                child.join(10)
                if child.is_alive():
                    child.kill()
                    child.join()
                    self.fail("child hung")
                self.assertEqual(child.exitcode, -signal.SIGKILL)
                n = Nexus(self.path, "demo")
                records = effects.inspect(n, "job")
                with _target_db(self.target) as remote:
                    self.assertEqual(remote.execute("SELECT COUNT(*) FROM deliveries")
                                     .fetchone()[0], count)
                events = [event["kind"] for event in n.history()
                          if event["kind"].startswith("effect.")]
                expected = ["effect.intent"] if state else []
                if state == "verified":
                    expected.append("effect.verified")
                self.assertEqual(events, expected)
                if state is None:
                    self.assertEqual(records, [])
                    continue
                record, = records
                self.assertEqual(record["state"], state)
                key = record["key"]
                self.assertEqual(record["payload"], {"amount": 42})
                with self.assertRaises(Error):
                    effects.begin(n, self.ticket, "publish", record["payload"])
                if state == "unknown":
                    self.assertIsNone(record["receipt"])
                    self.assertEqual(n.status("job")["next_action"], "reconcile")
                    with self.assertRaises(Error):
                        n.finish(self.ticket, {"ok": True})
                    with self.assertRaises(Error):
                        n.release(self.ticket, "restart")
                    with self.assertRaises(Error):
                        n.change("job", {"amount": 9})

                    def verify(k, receipt):
                        # This would block if resolution held the writer lock.
                        self.assertEqual(effects.inspect(n, "job")[0]["key"], k)
                        return _confirmed(self.target, k, receipt)

                    if count == 0:
                        with self.assertRaises(Error):
                            effects.resolve(n, key, {"amount": 42}, verify)
                        self.assertEqual(effects.inspect(n, "job"), records)
                        continue
                    effects.resolve(n, key, {"amount": 42}, verify)
                reopened = Nexus(self.path, "demo")
                final, = effects.inspect(reopened, "job")
                self.assertEqual(final["state"], "verified")
                self.assertEqual(final["receipt"], {"amount": 42})
                self.assertTrue(_confirmed(self.target, key, final["receipt"]))
                reopened.finish(self.ticket, {"ok": True})

    def test_untrusted_receipts_and_cancellation(self):
        self.prepare()
        n = self.n
        key = effects.begin(n, self.ticket, "publish", {"amount": 42})
        with self.assertRaises(Error):
            effects.begin(n, self.ticket, "other", {"amount": 17})
        n.cancel("job")
        for value in (False, None, 1, "yes"):
            with self.assertRaises(Error):
                effects.resolve(n, key, {"id": 1}, lambda k, r: value)

        def offline(k, r):
            raise TimeoutError

        with self.assertRaises(TimeoutError):
            effects.resolve(n, key, {"id": 1}, offline)
        self.assertEqual(effects.inspect(n, "job")[0]["state"], "unknown")
        effects.resolve(n, key, {"id": 1}, lambda k, r: k == key and r == {"id": 1})
        with self.assertRaises(Error):
            effects.resolve(n, key, {"id": 2}, lambda k, r: True)
        with self.assertRaises(Error):
            effects.begin(n, self.ticket, "other", {"amount": 17})
        self.assertEqual(n.status("job")["state"], "cancelled")
        self.assertEqual(effects.inspect(n, "job")[0]["receipt"], {"id": 1})

    def test_reassignment_cannot_replay(self):
        self.prepare()
        n = self.n
        key = effects.begin(n, self.ticket, "publish", {"amount": 42})
        effects.resolve(n, key, {"id": 1}, lambda k, r: k == key)
        n.release(self.ticket, "handoff")
        current = n.claim("job", "agent")
        with self.assertRaises(Error):
            effects.begin(n, self.ticket, "another", {})
        for amount in (42, 9):
            with self.assertRaises(Error):
                effects.begin(n, current, "publish", {"amount": amount})
        self.assertEqual([item["key"] for item in effects.inspect(n, "job")], [key])

    def test_recovery_blocks_reassignment_until_verified(self):
        self.prepare()
        key = effects.begin(self.n, self.ticket, "publish", {"amount": 42})
        later = self.n.clock() + 120
        n = Nexus(self.path, "demo", clock=lambda: later)
        n.recover()
        self.assertNotIn("job", n.ready())
        with self.assertRaises(Error):
            n.claim("job", "agent")
        effects.resolve(n, key, {"id": 1}, lambda k, r: k == key)
        n.recover()
        current = n.claim("job", "agent")
        self.assertNotEqual(current["epoch"], self.ticket["epoch"])

    def test_competing_reconciliation_cannot_overwrite(self):
        self.prepare()
        n = self.n
        key = effects.begin(n, self.ticket, "publish", {"amount": 42})

        def slow_verifier(k, receipt):
            effects.resolve(n, k, {"id": 2}, lambda k, r: k == key)
            return True

        with self.assertRaises(Error):
            effects.resolve(n, key, {"id": 1}, slow_verifier)
        self.assertEqual(effects.inspect(n, "job")[0]["receipt"], {"id": 2})

    def test_void_requires_terminal_target_proof(self):
        self.prepare()
        n = self.n
        key = effects.begin(n, self.ticket, "publish", {"amount": 42})

        with _target_db(self.target) as target:
            target.execute("CREATE TABLE tombstones(key TEXT PRIMARY KEY)")
            target.execute("""
                CREATE TRIGGER reject_late BEFORE INSERT ON deliveries
                WHEN EXISTS(SELECT 1 FROM tombstones WHERE key=NEW.key)
                BEGIN SELECT RAISE(ABORT, 'permanently rejected'); END
            """)

        def terminal(k, proof):
            with _target_db(self.target) as target:
                rows = target.execute("""
                    SELECT key FROM tombstones WHERE key=?
                    EXCEPT SELECT key FROM deliveries
                """, (k,)).fetchall()
            return rows == [(k,)] and proof == {"tombstone": k}

        with self.assertRaises(Error):
            effects.void(n, key, {"tombstone": key}, terminal)
        self.assertEqual(effects.inspect(n, "job")[0]["state"], "unknown")
        with _target_db(self.target) as target:
            target.execute("INSERT INTO tombstones VALUES (?)", (key,))
        effects.void(n, key, {"tombstone": key}, terminal)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "permanently rejected"):
            with _target_db(self.target) as target:
                target.execute("INSERT INTO deliveries VALUES (?, 42)", (key,))
        reopened = Nexus(self.path, "demo")
        item, = effects.inspect(reopened, "job")
        self.assertEqual(item["state"], "void")
        self.assertEqual(item["receipt"], {"tombstone": key})
        with self.assertRaises(Error):
            effects.resolve(reopened, key, {"amount": 42}, lambda k, r: True)
        with self.assertRaises(Error):
            effects.begin(reopened, self.ticket, "publish", {"amount": 42})
        reopened.release(self.ticket, "permanent rejection")
