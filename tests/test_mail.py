import subprocess
import sys
import tempfile
import textwrap
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from genesis_nexus import mail
from genesis_nexus.core import Error, Nexus


class MailTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "nexus.sqlite"
        self.now = 100
        self.n = self.open()
        for owner in ("ada", "bea", "cal"):
            self.n.register(owner, ["build"], verified=True)
        self.n.plan([
            {"id": "source", "capability": "build", "criteria": "Source output"},
            {"id": "recipient", "capability": "build", "criteria": "Recipient output"},
        ])

    def open(self):
        return Nexus(self.path, "alpha", clock=lambda: self.now)

    def crash(self, code):
        prelude = """
            import os
            import sys
            from unittest.mock import patch
            from genesis_nexus import mail
            from genesis_nexus.core import Nexus
            n = Nexus(sys.argv[1], "alpha", clock=lambda: 100)
        """
        result = subprocess.run(
            [sys.executable, "-B", "-c", textwrap.dedent(prelude) + textwrap.dedent(code),
             str(self.path)],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 71, result.stderr)

    def test_claim_and_outbox_survive_or_rollback_together(self):
        self.crash("""
            enqueue = mail.enqueue
            def enqueue_then_crash(*args):
                enqueue(*args)
                os._exit(71)
            with patch.object(mail, "enqueue", enqueue_then_crash):
                n.claim("source", "ada")
        """)
        n = self.open()
        self.assertEqual(n.status("source")["state"], "pending")
        self.assertEqual(mail.drain(n, "ada"), [])

        self.crash("""
            n.claim("source", "ada")
            os._exit(71)
        """)
        n = self.open()
        self.assertEqual(n.status("source")["state"], "running")
        (assignment,) = mail.drain(n, "ada")
        self.assertEqual(assignment["task"], "source")
        self.assertTrue(assignment["acknowledged"])
        self.assertFalse(assignment["consumed"])
        self.assertEqual(mail.consume(n, "ada", assignment["mid"]), {"kind": "assignment"})

    def test_lost_ack_and_consume_crashes_do_not_duplicate_receipt(self):
        ticket = self.n.claim("source", "ada")
        mail.send(self.n, ticket, "bea", {"value": 42}, "message")
        queued = mail.status(self.n, "message")
        self.assertFalse(queued["delivered"])
        self.assertFalse(queued["acknowledged"])
        self.assertFalse(queued["consumed"])
        with self.assertRaises(Error):
            mail.acknowledge(self.n, "bea", "message")
        with self.assertRaises(Error):
            mail.consume(self.n, "bea", "message")

        self.crash("""
            assert [item["mid"] for item in mail.deliver(n, "bea")] == ["message"]
            os._exit(71)
        """)
        n = self.open()
        delivered = mail.status(n, "message")
        self.assertTrue(delivered["delivered"])
        self.assertFalse(delivered["acknowledged"])
        self.assertFalse(delivered["consumed"])
        self.assertNotIn("payload", delivered)
        self.assertEqual(mail.deliver(n, "bea"), [delivered])
        self.assertEqual(mail.send(n, ticket, "bea", {"value": 42}, "message"), "message")

        self.crash("""
            event = Nexus.event
            def event_then_crash(self, db, kind, task, data):
                event(self, db, kind, task, data)
                os._exit(71)
            with patch.object(Nexus, "event", event_then_crash):
                mail.consume(n, "bea", "message")
        """)
        self.assertFalse(mail.status(self.open(), "message")["consumed"])
        self.crash("""
            assert mail.consume(n, "bea", "message") == {"value": 42}
            os._exit(71)
        """)
        n = self.open()
        with self.assertRaises(Error):
            mail.consume(n, "bea", "message")
        (acknowledged,) = mail.drain(n, "bea")
        self.assertTrue(acknowledged["acknowledged"])
        self.assertTrue(acknowledged["consumed"])
        self.assertEqual(mail.drain(n, "bea"), [])
        self.assertEqual(mail.acknowledge(n, "bea", "message"), acknowledged)
        kinds = [event["kind"] for event in n.history()]
        for kind in ("message_delivered", "message_consumed", "message_acknowledged"):
            self.assertEqual(kinds.count(kind), 1)
        self.assertLess(kinds.index("message_delivered"), kinds.index("message_consumed"))
        self.assertLess(kinds.index("message_consumed"), kinds.index("message_acknowledged"))

    def test_replay_checks_the_complete_envelope(self):
        ticket = self.n.claim("source", "ada")
        self.assertEqual(mail.send(self.n, ticket, "bea", {"a": 1, "b": 2}, "same"), "same")
        self.assertEqual(mail.send(self.n, ticket, "bea", {"b": 2, "a": 1}, "same"), "same")
        for recipient, payload in (("bea", {"a": 2, "b": 2}), ("cal", {"a": 1, "b": 2})):
            with self.subTest(recipient=recipient, payload=payload), self.assertRaises(Error):
                mail.send(self.n, ticket, recipient, payload, "same")
        with self.assertRaises(Error):
            mail.send(self.n, ticket, "unknown", {}, "unknown-recipient")
        with self.assertRaises(Error):
            mail.send(self.n, ticket, "bea", {"bad": float("nan")}, "invalid-json")
        with self.assertRaises(Error):
            mail.send(self.n, ticket, "bea", {"bad": {1: "text"}}, "invalid-key")
        (envelope,) = mail.drain(self.n, "bea")
        self.assertEqual(envelope["mid"], "same")
        self.assertEqual(mail.drain(self.n, "cal"), [])
        with self.assertRaises(Error):
            mail.acknowledge(self.n, "cal", "same")
        with self.assertRaises(Error):
            mail.consume(self.n, "cal", "same")
        self.assertEqual(mail.consume(self.n, "bea", "same"), {"a": 1, "b": 2})
        other = self.n.claim("recipient", "cal")
        with self.assertRaises(Error):
            mail.send(self.n, other, "bea", {"a": 1, "b": 2}, "same")

    def test_committed_ack_does_not_hide_an_unconsumed_message_after_restart(self):
        ticket = self.n.claim("source", "ada")
        mail.send(self.n, ticket, "bea", {"value": 42}, "message")
        self.crash("""
            assert [item["mid"] for item in mail.drain(n, "bea")] == ["message"]
            os._exit(71)
        """)
        n = self.open()
        self.assertTrue(mail.status(n, "message")["acknowledged"])
        self.assertEqual(mail.deliver(n, "bea"), [])
        (inbox,) = mail.drain(n, "bea")
        self.assertEqual(mail.consume(n, "bea", inbox["mid"]), {"value": 42})
        self.assertEqual(mail.drain(n, "bea"), [])

    def test_consumption_and_local_effect_survive_or_rollback_together(self):
        with self.n.tx() as db:
            db.execute("CREATE TABLE local_effect (value INTEGER NOT NULL)")
        ticket = self.n.claim("source", "ada")
        mail.send(self.n, ticket, "bea", {"value": 42}, "message")
        mail.drain(self.n, "bea")
        consume_and_write = textwrap.dedent("""
            with n.tx() as db:
                payload = mail.consume_in_transaction(db, n, "bea", "message")
                db.execute("INSERT INTO local_effect VALUES (?)", (payload["value"],))
        """)
        self.crash(consume_and_write + "    os._exit(71)\n")
        n = self.open()
        self.assertFalse(mail.status(n, "message")["consumed"])
        with n.tx() as db:
            self.assertEqual(db.execute("SELECT value FROM local_effect").fetchall(), [])

        self.crash(consume_and_write + "os._exit(71)\n")
        n = self.open()
        self.assertTrue(mail.status(n, "message")["consumed"])
        with n.tx() as db:
            with self.assertRaises(Error):
                mail.consume_in_transaction(db, n, "bea", "message")
            self.assertEqual([row["value"] for row in db.execute("SELECT value FROM local_effect")], [42])

    def test_concurrent_transitions_record_one_message_and_one_consumer(self):
        ticket = self.n.claim("source", "ada")

        def race(operation):
            start = Barrier(2, timeout=5)

            def contender(value):
                n = self.open()
                start.wait()
                try:
                    return operation(n, value)
                except Error:
                    return None

            with ThreadPoolExecutor(max_workers=2) as executor:
                return list(executor.map(contender, (1, 2)))

        def send(n, value):
            return mail.send(n, ticket, "bea", {"value": value}, "message")

        sends = race(send)
        self.assertEqual(sends.count("message"), 1)
        self.assertEqual(sends.count(None), 1)
        (first, second) = race(lambda n, _: mail.drain(n, "bea"))
        self.assertEqual(first, second)
        self.assertEqual([item["mid"] for item in first], ["message"])
        consumes = race(lambda n, _: mail.consume(n, "bea", "message"))
        self.assertIn({"value": sends.index("message") + 1}, consumes)
        self.assertEqual(consumes.count(None), 1)
        kinds = [event["kind"] for event in self.n.history()
                 if event["data"].get("mid") == "message"]
        self.assertEqual(kinds, ["message_queued", "message_delivered",
                                 "message_acknowledged", "message_consumed"])

    def test_replies_are_linked_to_a_delivered_message_in_the_same_project(self):
        source = self.n.claim("source", "ada")
        receiver = self.n.claim("recipient", "bea")
        mail.send(self.n, source, "bea", {"kind": "question"}, "question")
        reply = {"kind": "answer", "reply_to": "question"}
        with self.assertRaises(Error):
            mail.send(self.n, receiver, "ada", reply, "answer")
        mail.drain(self.n, "bea")
        with self.assertRaises(Error):
            mail.send(self.n, receiver, "cal", reply, "answer")
        with self.assertRaises(Error):
            mail.send(self.n, source, "bea", reply, "answer")
        mail.send(self.n, receiver, "ada", reply, "answer")
        self.assertEqual(mail.status(self.n, "answer")["reply_to"], "question")
        mail.drain(self.n, "ada")
        self.assertEqual(mail.consume(self.n, "ada", "answer"), reply)

        other = Nexus(self.path.with_name("other.sqlite"), "beta", clock=lambda: self.now)
        other.register("ada", ["build"], verified=True)
        other.register("bea", ["build"], verified=True)
        other.plan([{"id": "recipient", "capability": "build", "criteria": "Other output"}])
        other_receiver = other.claim("recipient", "bea")
        with self.assertRaises(Error):
            mail.send(other, other_receiver, "ada", reply, "answer")
        self.assertEqual(mail.send(other, other_receiver, "ada", {"scope": "beta"}, "answer"), "answer")
        self.assertEqual(mail.status(other, "answer")["project"], "beta")
        self.assertEqual(mail.status(self.n, "answer")["project"], "alpha")
        with self.assertRaises(Error):
            Nexus(self.path, "beta", clock=lambda: self.now)

    def test_expiry_and_same_owner_reassignment_fence_old_messages(self):
        old = self.n.claim("source", "ada", ttl=3)
        mail.send(self.n, old, "bea", {"old": "delivered"}, "old-receipt")
        mail.deliver(self.n, "bea")
        mail.send(self.n, old, "bea", {"old": "queued"}, "old-queue")
        self.now = 104
        with self.assertRaises(Error):
            mail.consume(self.n, "bea", "old-receipt")
        self.assertEqual(mail.drain(self.n, "bea"), [])
        self.n.recover()
        current = self.n.claim("source", "ada")
        self.assertGreater(current["epoch"], old["epoch"])
        with self.assertRaises(Error):
            mail.send(self.n, old, "bea", {"old": "queued"}, "old-queue")
        with self.assertRaises(Error):
            mail.acknowledge(self.n, "bea", "old-receipt")
        with self.assertRaises(Error):
            mail.consume(self.n, "bea", "old-receipt")
        self.assertFalse(mail.status(self.n, "old-queue")["delivered"])
        receipt = mail.status(self.n, "old-receipt")
        self.assertTrue(receipt["delivered"])
        self.assertFalse(receipt["acknowledged"])
        self.assertFalse(receipt["consumed"])
        mail.send(self.n, current, "bea", {"new": True}, "new-message")
        self.assertEqual([row["mid"] for row in mail.drain(self.n, "bea")], ["new-message"])
        self.assertEqual(mail.consume(self.n, "bea", "new-message"), {"new": True})

    def test_cancellation_fences_all_descendant_replies(self):
        self.n.register("ada", ["build"], verified=True, capacity=2)
        self.n.plan([{"id": "followup", "capability": "build", "criteria": "Follow-up output"}])
        source = self.n.claim("source", "ada")
        receiver = self.n.claim("recipient", "bea")
        followup = self.n.claim("followup", "ada")
        mail.send(self.n, source, "bea", {}, "question")
        mail.drain(self.n, "bea")
        mail.send(self.n, receiver, "ada", {"reply_to": "question"}, "answer")
        mail.drain(self.n, "ada")
        mail.send(self.n, followup, "bea", {"reply_to": "answer"}, "delivered-followup")
        mail.deliver(self.n, "bea")
        mail.send(self.n, followup, "bea", {"reply_to": "answer"}, "queued-followup")
        self.n.cancel("source")

        offered = [row["mid"] for row in mail.drain(self.n, "bea")]
        self.assertNotIn("queued-followup", offered)
        self.assertNotIn("delivered-followup", offered)
        self.assertFalse(mail.status(self.n, "queued-followup")["delivered"])
        self.assertTrue(mail.status(self.n, "delivered-followup")["delivered"])
        self.assertFalse(mail.status(self.n, "delivered-followup")["acknowledged"])
        with self.assertRaises(Error):
            mail.consume(self.n, "bea", "delivered-followup")
        with self.assertRaises(Error):
            mail.send(self.n, receiver, "ada", {"reply_to": "delivered-followup"}, "new-reply")
