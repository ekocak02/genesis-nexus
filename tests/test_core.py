"""Core invariants including sustained contention between separate processes."""
import multiprocessing
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from genesis_nexus import Nexus, Error


def task(name, *deps, **kwargs):
    return dict(id=name, capability="work", depends=list(deps), criteria="valid", **kwargs)


def race(path, owner, barrier, output):
    n = Nexus(path, "lab")
    won = {}
    for i in range(100):
        barrier.wait(timeout=20)
        try:
            won[i] = n.claim(f"t{i}", owner, ttl=600)
        except Error as exc:
            if "running" not in str(exc):
                raise
    output.put(won)


class Core(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "run.db"
        self.now = 100
        self.n = Nexus(self.path, "lab", clock=lambda: self.now)
        self.n.register("a", ["work"], verified=True)

    def test_races(self):
        n = Nexus(self.path, "lab")
        n.register("b", ["work"], verified=True, capacity=100)
        n.register("c", ["work"], verified=True, capacity=100)
        n.plan([task(f"t{i}") for i in range(100)])
        ctx = multiprocessing.get_context("spawn")
        output = ctx.Queue()
        barrier = ctx.Barrier(2)
        racers = [ctx.Process(target=race, args=(self.path, o, barrier, output))
                  for o in ("b", "c")]
        for racer in racers:
            racer.start()
            self.addCleanup(racer.kill)
        left, right = [output.get(timeout=30) for _ in racers]
        for racer in racers:
            racer.join(10)
            self.assertEqual(racer.exitcode, 0)
        self.assertFalse(left.keys() & right.keys())
        self.assertEqual(set(left) | set(right), set(range(100)))
        for ticket in (left | right).values():
            n.release(ticket, "restart")
            current = n.claim(ticket["task"], ticket["owner"])
            with self.assertRaises(Error):
                n.finish(ticket, {"bad": True})
            n.finish(current, {"correct": True})
            self.assertEqual(n.status(ticket["task"])["result"], {"correct": True})

    def test_expiry(self):
        n = self.n
        n.plan([task("x")])
        old = n.claim("x", "a", ttl=1)
        self.now += 1
        with self.assertRaises(Error):
            n.renew(old)
        self.assertEqual(n.recover(), ["x"])
        current = n.claim("x", "a")
        self.now -= 2
        with self.assertRaises(Error):
            n.finish(current, {})
        self.assertEqual(n.recover(), ["x"])

    def test_quota_and_budget(self):
        n = self.n
        n.plan([task("x", budget=1), task("y")])
        n.register("b", ["work"])
        n.register("c", ["other"], verified=True)
        ticket = n.claim("x", "a")
        for owner in "abc":
            with self.assertRaises(Error):
                n.claim("y", owner)
        n.register("d", ["work"], verified=True)
        self.assertEqual(n.status("y")["eligible"], ["d"])
        n.release(ticket, "timeout")
        reopened = Nexus(self.path, "lab")
        self.assertEqual(reopened.status("x")["state"], "blocked")
        with self.assertRaises(Error):
            reopened.claim("x", "a")
        with self.assertRaises(Error):
            Nexus(self.path, "other")

    def test_graph_ready_does_not_guarantee_claim_eligibility(self):
        n = self.n
        n.plan([task("x"), task("y")])
        first = n.claim("x", "a")
        self.assertEqual(n.ready(), ["y"])
        status = n.status("y")
        self.assertEqual(status["eligible"], [])
        self.assertEqual(status["unavailable"], {"a": "capacity exhausted"})
        with self.assertRaisesRegex(Error, "capacity exhausted"):
            n.claim("y", "a")
        n.release(first, "handoff")
        self.assertEqual(n.status("y")["eligible"], ["a"])

    def test_inspection_observes_clock_and_fences_expired_ticket(self):
        n = self.n
        n.plan([task("x", budget=5, max_attempts=5)])
        for inspect in (n.ready, n.history, lambda: n.status("x"), lambda: n.handoff("x")):
            with self.subTest(inspect=inspect):
                old = n.claim("x", "a", ttl=1)
                self.now += 1
                inspect()
                # Read the persisted state directly so a second Nexus call cannot
                # hide whether the inspection itself observed the expiry.
                with closing(sqlite3.connect(self.path)) as db:
                    self.assertEqual(db.execute("SELECT last FROM metadata").fetchone(), (self.now,))
                    self.assertEqual(db.execute("SELECT state,expires FROM tasks WHERE id='x'").fetchone(),
                                     ("running", None))
                    self.assertEqual(db.execute("SELECT kind FROM events ORDER BY seq DESC LIMIT 1").fetchone(),
                                     ("fence",))
                with self.assertRaisesRegex(Error, "expired ticket"):
                    n.finish(old, {})
                self.assertEqual(n.recover(), ["x"])

    def test_graph(self):
        n = self.n
        for invalid in ([task("x", "y")], [task("x", "y"), task("y", "x")]):
            with self.assertRaises(Error):
                n.plan(invalid)
            self.assertEqual(n.ready(), [])
        n.plan([task("x"), task("y"), task("z", "x", "y", independent=True)])
        for name in "xy":
            self.assertNotIn("z", n.ready())
            ticket = n.claim(name, "a")
            n.finish(ticket, {"ok": True})
            n.review(name, ticket["revision"], True, "pass")
        with self.assertRaises(Error):
            n.claim("z", "a")
        n.register("b", ["work"], verified=True)
        self.assertEqual(n.ready(), ["z"])
        old = n.claim("z", "b")
        before = n.handoff("z")
        n.change("x", {"input": 2})
        self.assertEqual(n.status("y")["state"], "accepted")
        self.assertGreater(n.status("z")["revision"], before["revision"])
        with self.assertRaises(Error):
            n.finish(old, {})

    def test_review_and_cancel(self):
        n = self.n
        n.plan([task("x")])
        first = n.claim("x", "a")
        with self.assertRaises(Error):
            n.finish(dict(first, epoch=True), {})
        n.finish(first, {})
        n.review("x", first["revision"], False, "fail")
        second = n.claim("x", "a")
        n.finish(second, {})
        with self.assertRaises(Error):
            n.review("x", first["revision"], True, "late")
        n.cancel("x")
        with self.assertRaises(Error):
            n.review("x", second["revision"], True, "late")
        self.assertEqual(n.status("x")["state"], "cancelled")

    def test_foreign_ticket(self):
        other = Nexus(self.path.with_suffix(".other"), "lab")
        other.register("a", ["work"], verified=True)
        self.n.plan([task("x")])
        other.plan([task("x")])
        foreign = other.claim("x", "a")
        actual = self.n.claim("x", "a")
        with self.assertRaises(Error):
            self.n.finish(foreign, {})
        self.n.finish(actual, {"local": True})

    def test_human_approved_switch_and_failure_limit(self):
        n = self.n
        n.plan([task("x", inputs={"count": 3}, budget=10, max_attempts=2)])
        first = n.claim("x", "a")
        before = n.handoff("x")
        n.release(first, "provider quota hit")
        n.set_available("a", False, "quota")
        n.register("b", ["work"], verified=True)
        reopened = Nexus(self.path, "lab")
        self.assertEqual(reopened.status("x")["eligible"], ["b"])
        self.assertIn("quota", reopened.status("x")["unavailable"]["a"])
        with self.assertRaises(Error):
            reopened.claim("x", "a")
        second = reopened.claim("x", "b")
        self.assertEqual(before, reopened.handoff("x"))
        reopened.release(second, "provider failed")
        final = Nexus(self.path, "lab")
        self.assertEqual(final.status("x")["blocker"], "attempt limit")
        with self.assertRaises(Error):
            final.claim("x", "b")
        self.assertEqual(final.status("x")["attempts"], 2)

    def test_transitive_producer(self):
        n = self.n
        n.register("b", ["work"], verified=True)
        n.plan([task("x"), task("y", "x"), task("z", "y", independent=True)])
        for name, owner in (("x", "a"), ("y", "b")):
            ticket = n.claim(name, owner)
            n.finish(ticket, {"name": name})
            n.review(name, ticket["revision"], True, "ok")
        self.assertEqual(n.status("z")["eligible"], [])
        with self.assertRaises(Error):
            n.claim("z", "a")

    def test_invalid_startup_clock_never_restores_old_lease(self):
        self.n.plan([task("x")])
        ticket = self.n.claim("x", "a")
        with self.assertRaises(Error):
            Nexus(self.path, "lab", clock=lambda: float("nan"))
        with self.assertRaises(Error):
            self.n.finish(ticket, {})
        self.assertEqual(self.n.recover(), ["x"])

    def test_parallel_join(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        n = self.n
        n.register("b", ["work"], verified=True)
        n.plan([task("x"), task("y"), task("join", "x", "y")])
        barrier = Barrier(2)

        def work(name, owner):
            ticket = n.claim(name, owner)
            barrier.wait(timeout=10)
            n.finish(ticket, {"name": name})
            return ticket["revision"]

        with ThreadPoolExecutor(max_workers=2) as pool:
            left = pool.submit(work, "x", "a")
            right = pool.submit(work, "y", "b")
            n.review("x", left.result(), True, "pass")
            self.assertNotIn("join", n.ready())
            n.review("y", right.result(), True, "pass")
        self.assertEqual(n.ready(), ["join"])
        n.claim("join", "a")
        with self.assertRaises(Error):
            n.claim("join", "b")

    def test_revocation_survives_reverification(self):
        n = self.n
        n.plan([task("x")])
        old = n.claim("x", "a")
        n.register("a", [], verified=False)
        status = n.status("x")
        with self.subTest("status"):
            self.assertEqual((status["blocker"], status["next_action"]),
                             ("revoked capability", "recover"))
        with self.assertRaises(Error):
            n.finish(old, {})
        n = Nexus(self.path, "lab", clock=lambda: self.now)
        n.register("a", ["work"], verified=True)
        with self.subTest("reverification"), self.assertRaises(Error):
            n.finish(old, {"stale": True})
        self.assertEqual(n.recover(), ["x"])
        fresh = n.claim("x", "a")
        self.assertGreater(fresh["epoch"], old["epoch"])
        n.finish(fresh, {"fresh": True})

    def test_revocation_preserves_effect_and_unaffected_assignment(self):
        from genesis_nexus import effects
        n = self.n
        n.register("a", ["work", "other"], verified=True, capacity=2)
        n.plan([task("x"), dict(task("y"), capability="other")])
        old = n.claim("x", "a")
        unaffected = n.claim("y", "a")
        key = effects.begin(n, old, "publish", {"amount": 42})
        n.register("a", ["other"], verified=True)
        self.assertEqual(n.status("x")["next_action"], "reconcile")
        self.assertEqual(n.recover(), [])
        n.finish(unaffected, {})
        effects.resolve(n, key, {"id": 1}, lambda k, r: k == key)
        self.assertEqual(n.status("x")["next_action"], "recover")
        self.assertEqual(n.recover(), ["x"])
        self.assertEqual(n.status("x")["eligible"], [])

    def test_clock_rollback_after_rejected_claim(self):
        self.now = 10
        n = Nexus(self.path.with_suffix(".clock"), "lab", clock=lambda: self.now)
        n.register("a", ["work"], verified=True)
        n.plan([task("x")])
        t = n.claim("x", "a")
        self.now = 35
        with self.assertRaisesRegex(Error, "running"):
            n.claim("x", "a")
        self.now = 15
        with self.assertRaisesRegex(Error, "expired"):
            n.finish(t, {"late": True})
        self.assertEqual(n.recover(), ["x"])
        self.assertIsNone(n.status("x")["result"])

    def test_clock_error_preserves_sample_only(self):
        n = self.n
        n.plan([task("x")])
        t = n.claim("x", "a")
        self.now += 10
        with self.assertRaisesRegex(Error, "abort"):
            with n.tx() as db:
                n.event(db, "partial", "x", {})
                raise Error("abort")
        self.now -= 1
        self.assertFalse(any(e["kind"] == "partial" for e in n.history()))
        with self.assertRaisesRegex(Error, "expired"):
            n.finish(t, {})

    def test_clock_expiry_while_host_holds_writer(self):
        n = self.n
        n.plan([task("x")])
        t = n.claim("x", "a", ttl=2)
        with self.assertRaisesRegex(Error, "expired"):
            with n.tx() as db:
                n.check(db, t)
                n.event(db, "partial", "x", {})
                self.now += 2
        self.assertFalse(any(e["kind"] == "partial" for e in n.history()))
        self.assertEqual(n.recover(), ["x"])
