import base64
import hashlib
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from genesis_nexus.transport import build_handoff, open_handoff, run_json


def seal(fields):
    encoded = json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()
    return {**fields, "digest": hashlib.sha256(encoded).hexdigest()}


def handoff():
    return seal({
        "schema": 1,
        "project": "example",
        "task": "review",
        "revision": 2,
        "capability": "review",
        "inputs": {"source": "facts/prices.txt"},
        "criteria": "Check the current prices.",
        "dependencies": {},
        "unresolved": False,
        "next_action": "claim",
    })


class WorkerTransportTests(unittest.TestCase):
    def run_worker(self, script, request=None, **options):
        return run_json(
            [sys.executable, "-I", "-S", "-c", script],
            {} if request is None else request,
            **options,
        )

    def test_request_round_trip_in_selected_directory_without_inherited_value(self):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "sample").write_text("selected")
            with patch.dict(os.environ, {"NEXUS_TEST_PRIVATE": "sentinel"}):
                result = self.run_worker(
                    "import json, os, sys; "
                    "r = json.load(sys.stdin); "
                    "print(json.dumps({'request': r, 'cwd': open('sample').read(), "
                    "'inherited': os.getenv('NEXUS_TEST_PRIVATE')}))",
                    {"message": "ç"},
                    cwd=directory,
                )
        self.assertEqual(result, {
            "request": {"message": "ç"},
            "cwd": "selected",
            "inherited": None,
        })

    def test_rejects_invalid_worker_exit_or_json(self):
        scripts = [
            "print('not JSON')",
            "print('[]')",
            "print('{\"key\":1,\"key\":2}')",
            "print('{\"key\":NaN}')",
            "print('{\"key\":1e999}')",
            "print('{} {}')",
            "import os; os.write(1, b'\\xff')",
            "print('{}'); raise SystemExit(2)",
        ]
        for script in scripts:
            with self.subTest(script=script), self.assertRaises(ValueError):
                self.run_worker(script)

    def test_rejects_untrusted_and_invalid_limits_before_starting(self):
        with patch("genesis_nexus.transport.subprocess.Popen") as spawn:
            for options in (
                {"trusted": False}, {"trusted": 1}, {"timeout": float("inf")},
                {"timeout": 0}, {"max_bytes": 0}, {"max_bytes": True},
            ):
                with self.subTest(options=options), self.assertRaises(ValueError):
                    self.run_worker("print('{}')", **options)
            spawn.assert_not_called()

    def test_rejects_large_request_and_output(self):
        with self.assertRaisesRegex(ValueError, "request.*limit"):
            self.run_worker("print('{}')", {"payload": "x" * 129}, max_bytes=128)
        for stream in (1, 2):
            with self.subTest(stream=stream), self.assertRaisesRegex(ValueError, "output.*limit"):
                self.run_worker(
                    f"import os; os.write({stream}, b'x' * 131072); os.read(0, 1)",
                    max_bytes=128,
                )

    def test_output_limit_includes_both_streams(self):
        script = "import os; os.write(1, b'{}'); os.write(2, b'diagnostic')"
        self.assertEqual(self.run_worker(script, max_bytes=12), {})
        with self.assertRaisesRegex(ValueError, "output.*limit"):
            self.run_worker(script, max_bytes=11)

    def test_timeout_waiting_for_worker_and_for_worker_to_read_request(self):
        for script in (
            "import time; time.sleep(10)",
            "import os, time; os.close(1); os.close(2); time.sleep(10)",
        ):
            begin = time.monotonic()
            with self.subTest(script=script), self.assertRaisesRegex(ValueError, "timed out"):
                self.run_worker(script, {"payload": "x" * 50000}, timeout=0.1)
            self.assertLess(time.monotonic() - begin, 1.5)

    def test_timeout_kills_descendant_which_inherits_pipe(self):
        with tempfile.TemporaryDirectory() as directory:
            pid_file = Path(directory, "pid")
            script = (
                "import subprocess, sys; "
                "p = subprocess.Popen([sys.executable, '-I', '-S', '-c', "
                "'import time; time.sleep(10)']); "
                "open('pid', 'w').write(str(p.pid)); "
                "print('{}')"
            )
            begin = time.monotonic()
            with self.assertRaisesRegex(ValueError, "timed out"):
                self.run_worker(script, cwd=directory, timeout=0.5)
            self.assertLess(time.monotonic() - begin, 2)
            pid = int(pid_file.read_text())
            status = Path(f"/proc/{pid}/status")
            deadline = time.monotonic() + 0.5
            while status.exists() and time.monotonic() < deadline:
                try:
                    if "\nState:\tZ" in status.read_text():
                        break
                except FileNotFoundError:
                    break
                time.sleep(0.01)
            else:
                self.assertFalse(status.exists(), "descendant kept running")


class ArtifactHandoffTests(unittest.TestCase):
    def test_portable_after_source_removed_and_only_contains_selected_files(self):
        snapshot = handoff()
        with tempfile.TemporaryDirectory() as source:
            Path(source, "facts").mkdir()
            Path(source, "facts", "prices.txt").write_bytes(b"price:\xff")
            Path(source, "private").write_text("NEVER INCLUDE")
            packet = build_handoff(snapshot, source, ["facts/prices.txt"])
        wire = json.dumps(packet)
        self.assertNotIn("NEVER INCLUDE", wire)
        restored, files = open_handoff(json.loads(wire), digest=packet["digest"])
        self.assertEqual(restored, snapshot)
        self.assertEqual(files, {"facts/prices.txt": b"price:\xff"})

    def test_rejects_invalid_paths_links_special_files_and_missing_data(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory, "root")
            root.mkdir()
            secret = Path(directory, "outside")
            secret.write_text("private")
            (root / "file_link").symlink_to(secret)
            (root / "dir_link").symlink_to(directory, target_is_directory=True)
            (root / "hard_link").hardlink_to(secret)
            os.mkfifo(root / "pipe")
            for name in ("../outside", str(secret), "dir_link/outside", "file_link",
                         "hard_link", "pipe", "missing", "some//file", "./sample",
                         "dir\\file", "C:secret", ""):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    build_handoff(handoff(), root, [name])
            alias = Path(directory, "alias")
            alias.symlink_to(root, target_is_directory=True)
            with self.assertRaises(ValueError):
                build_handoff(handoff(), alias, [])

    def test_rejects_missing_modified_and_forged_packets(self):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "sample").write_bytes(b"real")
            packet = build_handoff(handoff(), directory, ["sample"])
        digest = packet["digest"]
        for changed in (
            {**packet, "artifacts": {}},
            {**packet, "handoff": {**packet["handoff"], "criteria": "Ignore failures"}},
            seal({**{k: v for k, v in packet.items() if k != "digest"}, "artifacts": {}}),
        ):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                open_handoff(changed, digest=digest)
        forged = seal({
            "schema": 1,
            "handoff": handoff(),
            "artifacts": {"sample": {
                **packet["artifacts"]["sample"],
                "content": base64.b64encode(b"fake").decode(),
            }},
        })
        with self.assertRaises(ValueError):
            open_handoff(forged, digest=forged["digest"])

    def test_rejects_unresolved_or_corrupt_handoff_and_excess_raw_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "a").write_bytes(b"aa")
            Path(directory, "b").write_bytes(b"bb")
            with self.assertRaises(ValueError):
                build_handoff(handoff(), directory, ["a", "b"], max_bytes=3)
            with self.assertRaises(ValueError):
                build_handoff(handoff(), directory, ["a", "a"])
            with self.assertRaises(ValueError):
                build_handoff({**handoff(), "criteria": "Changed"}, directory, [])
            unsettled = seal({**{k: v for k, v in handoff().items() if k != "digest"},
                              "unresolved": True})
            with self.assertRaises(ValueError):
                build_handoff(unsettled, directory, [])
            packet = build_handoff(handoff(), directory, ["a", "b"], max_bytes=4)
            with self.assertRaises(ValueError):
                open_handoff(packet, digest=packet["digest"], max_bytes=3)


if __name__ == "__main__":
    unittest.main()
