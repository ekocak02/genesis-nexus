import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class CliTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.cwd = Path(directory.name)
        self.db = self.cwd / "nexus.sqlite3"
        self.env = dict(os.environ, PYTHONPATH=str(ROOT), PYTHONDONTWRITEBYTECODE="1")

    def run_cli(self, *args, code=0, project="example"):
        process = subprocess.run(
            [sys.executable, "-m", "genesis_nexus", "--db", str(self.db),
             "--project", project, *args],
            cwd=self.cwd,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=5,
        )
        self.assertEqual(process.returncode, code, process.stdout + process.stderr)
        if code:
            self.assertEqual(process.stdout, "")
            self.assertNotIn("Traceback", process.stderr)
            return process.stderr
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def plan(self):
        self.run_cli("register", "worker", "calculate", "--verified")
        self.run_cli("plan", json.dumps([
            {"id": "total", "capability": "calculate", "inputs": {"prices": [2, 3]},
             "criteria": "The sum equals 5."},
        ]))

    def test_reviewed_result_survives_new_processes(self):
        self.plan()
        self.assertEqual(self.run_cli("ready"), ["total"])
        status = self.run_cli("status", "total")
        self.assertEqual(status["eligible"], ["worker"])
        self.assertTrue(status["next_action"])
        self.assertEqual(status["criteria"], "The sum equals 5.")

        ticket = self.run_cli("claim", "total", "worker")
        self.assertEqual(self.run_cli("status", "total")["owner"], "worker")
        self.run_cli("finish", json.dumps(ticket), '{"sum": 5}')
        submitted = self.run_cli("status", "total")
        self.assertEqual(submitted["state"], "submitted")
        self.run_cli("review", "total", str(ticket["revision"]), "accept", "Verified arithmetic")

        accepted = self.run_cli("status", "total")
        self.assertEqual(accepted["state"], "accepted")
        self.assertEqual(accepted["result"], {"sum": 5})
        self.assertEqual(self.run_cli("ready"), [])
        handoff = self.run_cli("handoff", "total")
        self.assertEqual(handoff["project"], "example")
        self.assertEqual(handoff["task"], "total")
        self.assertEqual(handoff["revision"], accepted["revision"])
        self.assertTrue(handoff["digest"])
        self.assertTrue(self.run_cli("history"))
        self.assertIn("project", self.run_cli("status", "total", project="other", code=1).lower())

    def test_reassigned_owner_cannot_submit_with_previous_ticket(self):
        self.plan()
        first = self.run_cli("claim", "total", "worker")
        self.run_cli("release", json.dumps(first), "Worker restarted")
        second = self.run_cli("claim", "total", "worker")
        self.assertGreater(second["epoch"], first["epoch"])
        self.assertIn("stale", self.run_cli("finish", json.dumps(first), '{"sum": 5}', code=1).lower())
        still_running = self.run_cli("status", "total")
        self.assertEqual(still_running["epoch"], second["epoch"])
        self.assertEqual(still_running["state"], "running")
        self.run_cli("finish", json.dumps(second), '{"sum": 5}')

    def test_mail_and_effects_remain_visible_on_reopen(self):
        self.plan()
        ticket = json.dumps(self.run_cli("claim", "total", "worker"))
        self.run_cli("send", ticket, "worker", "note", '{"sum": 5}')
        queued = self.run_cli("mail-status", "note")
        self.assertFalse(queued["delivered"])
        self.assertFalse(queued["acknowledged"])
        self.run_cli("drain", "worker")
        self.assertEqual(self.run_cli("consume", "worker", "note"), {"sum": 5})
        consumed = self.run_cli("mail-status", "note")
        self.assertTrue(consumed["delivered"])
        self.assertTrue(consumed["acknowledged"])
        self.assertTrue(consumed["consumed"])
        self.run_cli("consume", "worker", "note", code=1)

        key = self.run_cli("begin-effect", ticket, "example-write", '{"sum": 5}')
        self.assertIn(key, json.dumps(self.run_cli("effects", "total")))
        status = self.run_cli("status", "total")
        self.assertEqual(status["blocker"], "unresolved effect")
        self.assertEqual(status["next_action"], "reconcile")
        self.run_cli("finish", ticket, '{"sum": 5}', code=1)

    def test_invalid_json_does_not_create_database(self):
        error = self.run_cli("plan", "{}", code=2)
        self.assertIn("JSON array", error)
        self.assertFalse(self.db.exists())

    def test_ambiguous_and_nonfinite_json_do_not_create_database(self):
        for inputs, diagnostic in (
            ('{"price": 1, "price": 2}', "duplicate JSON key"),
            ('{"price": [NaN]}', "nonfinite JSON number"),
            ('{"price": Infinity}', "nonfinite JSON number"),
            ('{"price": 1e999}', "nonfinite JSON number"),
        ):
            with self.subTest(inputs=inputs):
                self.assertIn(diagnostic, self.run_cli("change", "total", inputs, code=2))
                self.assertFalse(self.db.exists())

    def test_invalid_task_or_ticket_schema_does_not_create_database(self):
        for args in (
            ("plan", '[{"id":"total","capability":"calculate"}]'),
            ("plan", '[{"id":"total","capability":"calculate","criteria":"Approved","budget":false}]'),
            ("finish", '{"task":"total","owner":"worker","epoch":true,"revision":1}', '{}'),
            ("finish", '{"task":"total","owner":"worker","epoch":1,"revision":1,"extra":1}', '{}'),
            ("send", '{"task":"total","owner":"worker","epoch":1,"revision":1}',
             "worker", "note", '{"reply_to":null}'),
        ):
            with self.subTest(args=args):
                self.run_cli(*args, code=2)
                self.assertFalse(self.db.exists())
