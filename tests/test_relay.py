import json
import sys
import tempfile
import unittest
from pathlib import Path

from examples.relay import blind_review, market_floor, run
from genesis_nexus.core import Nexus
from genesis_nexus.transport import open_handoff


class RelayTests(unittest.TestCase):
    def test_worker_cannot_supply_owner(self):
        command = [sys.executable, "-I", "-c", 'import json; print(json.dumps(dict(floor=950,owner="admin")))']
        with self.assertRaisesRegex(ValueError, "market response"):
            market_floor({"competitors": [950]}, command)

    def test_interrupted_blind_review(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = run(root)
            history = Nexus(root / "relay.db", "relay").history()
            events = [e["kind"] for e in history if e["task"] == "review"]
            self.assertLess(events.index("defect_rejected"), events.index("review_interrupted"))
            self.assertLess(events.index("review_interrupted"), events.index("late_rejected"))
            self.assertEqual(events.count("review"), 2)
            documents = [e for e in history if e["task"] == "document"]
            submissions = [e["data"]["result"]["price"] for e in documents if e["kind"] == "finish"]
            self.assertEqual(submissions, [951, 950, 850])
            decisions = [e for e in documents if e["kind"] == "review"]
            self.assertEqual([e["data"]["accept"] for e in decisions], [False, True, True])
            first_claim = next(e for e in history if e["task"] == "review" and e["kind"] == "claim")
            self.assertLess(decisions[1]["seq"], first_claim["seq"])
            archive = json.loads((root / "handoff-1.json").read_text())
            digest = next(e["data"]["digest"] for e in history if e["kind"] == "review_packet")
            with self.assertRaises(ValueError):
                open_handoff({**archive, "artifacts": {}}, digest=digest)
            handoff, files = open_handoff(archive, digest=digest)
            self.assertNotIn("owner", handoff)
            self.assertNotIn("epoch", handoff)
            request = {"source": json.loads(files["source-1.json"]), "criteria": handoff["criteria"],
                       "document": handoff["dependencies"]["document"]["result"],
                       "revision": handoff["revision"]}
            self.assertEqual(blind_review(request)["score"], 4)
            with self.assertRaises(ValueError):
                blind_review({**request, "previous_conversation": "first reviewer only"})
        self.assertEqual(report["prices"], [950, 850])
        self.assertEqual(report["wrong"]["errors"], ["price"])
        self.assertTrue(report["late_rejected"])
        self.assertLess(report["killed_exit"], 0)
        self.assertEqual(report["barrier"], ["analysis", "design"])
        self.assertEqual(report["unchanged"], ["analysis", "design"])
        self.assertEqual(report["joins"], 2)
        self.assertEqual(report["current"]["price"], 850)
        self.assertEqual(report["current"]["score"], 4)
        self.assertEqual(len(report["assignments"]), 10)
        self.assertEqual(len(set(report["assignments"])), 10)
