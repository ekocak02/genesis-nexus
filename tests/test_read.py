"""Read the actual ledger without provisioning, observing the clock or recovering it."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from genesis_nexus import Nexus, effects


class ReadTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(root)
        self.path = self.root / "tasks #?.db"
        self.nexus = Nexus(self.path, "project", clock=lambda: 100)
        self.nexus.plan([
            dict(id="manual", capability="manual", inputs={"goal": "Goal"}, criteria="Proof"),
            dict(id="worker", capability="worker", criteria="Check", max_attempts=1, budget=1),
            dict(id="closed", capability="worker", criteria="Done"),
        ])
        self.nexus.register("actor", ["worker"], verified=True)
        self.claim = self.nexus.claim("worker", "actor", ttl=10)
        self.nexus.cancel("closed")

    def files(self):
        return {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.root.iterdir()}

    def test_existing_snapshot_and_events_do_not_write(self):
        from genesis_nexus import read

        before = self.files()
        directory_mtime = self.root.stat().st_mtime_ns
        with patch("sqlite3.connect", wraps=sqlite3.connect) as connect:
            with read.open_readonly(self.path) as db:
                self.assertEqual(read.open_tasks(db, "project"),
                                 [("manual", "pending", 1), ("worker", "running", 1)])
                worker = read.task(db, "worker", capability="worker")
                self.assertEqual((worker["revision"], worker["owner"], worker["expires"]), (1, "actor", 110))
                self.assertIsNone(read.task(db, "worker", capability="manual"))
                self.assertEqual(read.task_contract(db, "manual", capability="manual",
                                                    inputs_limit=4096, criteria_limit=1024),
                                 ("pending", 1, '{"goal":"Goal"}', "Proof"))
                self.assertEqual([json.loads(raw) for raw in read.event_data(db, "worker", "claim", limit=2)],
                                 [dict(self.claim, expires=110)])
                with self.assertRaises(sqlite3.OperationalError):
                    db.execute("UPDATE metadata SET last=999")
        self.assertEqual([call.args[0] for call in connect.call_args_list],
                         [self.path.as_uri() + "?mode=ro"])
        self.assertEqual(self.files(), before)
        self.assertEqual(self.root.stat().st_mtime_ns, directory_mtime)

    def test_missing_database_and_sidecars_are_never_created_or_recovered(self):
        from genesis_nexus import read

        missing = self.root / "missing.db"
        before = self.files()
        with self.assertRaises(FileNotFoundError), read.open_readonly(missing):
            pass
        self.assertEqual(self.files(), before)
        for suffix in ("-journal", "-wal", "-shm"):
            with self.subTest(suffix=suffix):
                sidecar = Path(str(self.path) + suffix)
                sidecar.write_bytes(b"unfinished")
                before = self.files()
                with self.assertRaises(ValueError), read.open_readonly(self.path):
                    pass
                self.assertEqual(self.files(), before)
                sidecar.unlink()

    def test_snapshot_rejects_wrong_project_schema_and_invalid_task(self):
        from genesis_nexus import read

        with read.open_readonly(self.path) as db:
            with self.assertRaises(read.ProjectMismatch):
                read.open_tasks(db, "other")
        for sql in ("UPDATE metadata SET version=2", "UPDATE tasks SET revision=0 WHERE id='closed'"):
            with self.subTest(sql=sql):
                with closing(sqlite3.connect(self.path)) as db:
                    db.execute(sql)
                    db.commit()
                before = self.files()
                with read.open_readonly(self.path) as db, self.assertRaises(ValueError):
                    read.open_tasks(db, "project")
                self.assertEqual(self.files(), before)
                with closing(sqlite3.connect(self.path)) as db:
                    db.execute("UPDATE metadata SET version=1")
                    db.commit()

    def test_wal_header_and_noncanonical_paths_are_rejected(self):
        from genesis_nexus import read

        alias = self.root / "alias.db"
        alias.symlink_to(self.path)
        with self.assertRaises(ValueError), read.open_readonly(alias):
            pass
        alias.unlink()
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
        before = self.files()
        with self.assertRaises(ValueError), read.open_readonly(self.path):
            pass
        self.assertEqual(self.files(), before)

    def test_bounded_contract_and_latest_event(self):
        from genesis_nexus import read

        with self.nexus.tx() as db:
            self.nexus.event(db, "note", "manual", {"text": "first"})
            self.nexus.event(db, "note", "manual", {"text": "ş" * 10})
            last = db.execute("SELECT MAX(seq) FROM events").fetchone()[0]
        before = self.files()
        with read.open_readonly(self.path) as db:
            self.assertIsNone(read.task_contract(db, "manual", capability="manual",
                                                 inputs_limit=4096, criteria_limit=4))
            self.assertIsNone(read.task_contract(db, "manual", capability="manual",
                                                 inputs_limit=2, criteria_limit=1024))
            self.assertEqual(read.event_data(db, "manual", "note", limit=1), ['{"text":"first"}'])
            self.assertEqual(read.latest_event(db, "manual", "note", max_bytes=20),
                             {"seq": last, "data": None})
            self.assertIsNone(read.latest_event(db, "manual", "absent", max_bytes=4096))
        self.assertEqual(self.files(), before)

    def test_effect_cleanup_and_revision_invalidation(self):
        from genesis_nexus import read

        key = effects.begin(self.nexus, self.claim, "file", {"path": "out.txt"})
        expected = dict(task="worker", key=key, payload='{"path":"out.txt"}',
                        state="unknown", revision=1, epoch=self.claim["epoch"], owner="actor")

        def inspect(state, records, invalidated):
            before = self.files()
            with read.open_readonly(self.path) as db:
                self.assertEqual(read.effect(db, "worker", "file"), state)
                self.assertEqual(read.effects_to_recover(db, "file", "cleaned", '{"outcome":"published"}'),
                                 records)
                self.assertEqual(read.invalidated_tasks(db, "worker", "undo"), invalidated)
                self.assertIsNone(read.effect(db, "manual", "file"))
            self.assertEqual(self.files(), before)

        inspect(dict(state="unknown", receipt=None), [expected], set())
        effects.resolve(self.nexus, key, {"outcome": "published"}, lambda *_: True)
        state = dict(state="verified", receipt='{"outcome":"published"}')
        inspect(state, [dict(expected, state="verified")], set())
        self.nexus.release(self.claim, "done")
        self.nexus.change("worker", {})
        with self.nexus.tx() as db:
            self.nexus.event(db, "undo", "worker", {"revision": 1})
            self.nexus.event(db, "cleaned", "worker", {"key": key})
        inspect(state, [], {"worker"})
        self.nexus.change("worker", {})
        inspect(state, [], set())
