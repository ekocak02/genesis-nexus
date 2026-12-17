"""Offline synthetic RELAY. Run with python -m examples.relay."""

import argparse
import hashlib
import json
import selectors
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from genesis_nexus import mail
from genesis_nexus.core import Error, Nexus
from genesis_nexus.transport import build_handoff, open_handoff, run_json

WORKER = [sys.executable, "-I", "-B", str(Path(__file__).resolve().with_name("relay_worker.py"))]
BRANCHES = ["research", "analysis", "design"]
CONTRACT = ("Check the source digest, branch evidence, product headline and exact TL price "
            "(higher of cheapest competitor and minimum price rounded up for target margin).")


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def interrupt_review(request):
    with tempfile.TemporaryDirectory() as clean, subprocess.Popen(
        WORKER + ["interrupt"], cwd=clean, env={}, stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, text=True,
    ) as worker, selectors.DefaultSelector() as selector:
        try:
            json.dump(request, worker.stdin)
            worker.stdin.close()
            selector.register(worker.stdout, selectors.EVENT_READ)
            require(selector.select(5) and worker.stdout.readline() == "checking evidence\n",
                    "review did not reach checkpoint")
        finally:
            worker.kill()
            code = worker.wait(timeout=5)
        require(code < 0, "reviewer unexpectedly exited normally")
        return code


def blind_review(request):
    with tempfile.TemporaryDirectory() as clean:
        return run_json(WORKER + ["review"], request, cwd=clean)


def market_floor(data, command):
    result = run_json(command, data)
    if set(result) != {"floor"} or type(result["floor"]) is not int or (
        result["floor"] != sorted(data["competitors"])[0]
    ):
        raise ValueError("invalid market response")
    return result


def run(directory):
    start = time.monotonic()
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "relay.db"
    if any(directory.iterdir()):
        raise FileExistsError("RELAY requires an empty directory")
    now = time.time() - 61

    def reopen():
        return Nexus(path, "relay", clock=lambda: now)

    n = reopen()
    sources = {
        "research": {"competitors": [950, 1050]},
        "analysis": {"unit_cost": 540, "margin": 25},
        "design": {"product": "Luma"},
    }
    for name in [*BRANCHES, "document", "first", "replacement"]:
        n.register(name, [name if name in BRANCHES or name == "document" else "review"],
                   verified=True)
    n.plan([
        {"id": "research", "capability": "research", "criteria": "Lowest competitor TL",
         "inputs": sources["research"]},
        {"id": "analysis", "capability": "analysis", "criteria": "Minimum whole TL for margin",
         "inputs": sources["analysis"]},
        {"id": "design", "capability": "design", "criteria": "Product plus ' ready for sale'",
         "inputs": sources["design"]},
        {"id": "document", "capability": "document", "criteria": CONTRACT, "depends": BRANCHES},
        {"id": "review", "capability": "review", "criteria": CONTRACT,
         "depends": ["document"], "independent": True},
    ])
    assignments = []

    def record(kind, data):
        with n.tx() as db:
            n.event(db, kind, "review", data)

    def assign(task, owner):
        ticket = n.claim(task, owner)
        inbox = reopen()
        [message] = [m for m in mail.drain(inbox, owner)
                     if m["task"] == task and m["epoch"] == ticket["epoch"] and not m["consumed"]]
        mid = message["mid"]
        require(mail.consume(inbox, owner, mid) == {"kind": "assignment"}, "bad assignment")
        assignments.append(mid)
        return ticket

    def accept(ticket, result):
        n.finish(ticket, result)
        n.review(ticket["task"], ticket["revision"], True, "checked against fixture")

    barrier = threading.Barrier(2, timeout=5)
    arrivals = []

    def branch(task):
        ticket = assign(task, task)
        data = n.status(task)["inputs"]
        if task == "research":
            result = market_floor(data, WORKER + ["research"])
        else:
            arrivals.append(task)
            barrier.wait()
            if task == "analysis":
                divisor = 100 - data["margin"]
                result = {"minimum": (data["unit_cost"] * 100 + divisor - 1) // divisor}
            else:
                result = {"headline": data["product"] + " ready for sale"}
        return ticket, result

    with ThreadPoolExecutor(max_workers=3) as pool:
        first = list(pool.map(branch, BRANCHES))
    for ticket, result in first:
        require("document" not in n.ready(), "premature join")
        accept(ticket, result)

    prices = []
    joins = []
    for round_number in (1, 2):
        require(n.ready() == ["document"], "join unavailable")
        ticket = assign("document", "document")
        require("document" not in n.ready(), "duplicate join")
        source = {k: v for b in BRANCHES for k, v in n.status(b)["inputs"].items()}
        evidence = {b: n.status(b)["result"] for b in BRANCHES}
        doc = {"source_digest": digest(source), "evidence": evidence,
               "headline": evidence["design"]["headline"],
               "price": max(evidence["research"]["floor"], evidence["analysis"]["minimum"])}
        if round_number == 1:
            n.finish(ticket, {**doc, "price": doc["price"] + 1})
            submitted = n.status("document")
            require(submitted["state"] == "submitted" and "review" not in n.ready(),
                    "premature review before decision")
            wrong = blind_review({"source": source, "document": submitted["result"],
                                  "criteria": submitted["criteria"], "revision": submitted["revision"]})
            require(wrong == {"errors": ["price"], "score": 3, "price": 951,
                              "revision": ticket["revision"]}, "missed 1 TL defect")
            n.review("document", ticket["revision"], False, "Blind check rejected price")
            record("defect_rejected", wrong)
            require(n.ready() == ["document"], "rejected document unlocked review")
            ticket = assign("document", "document")
        n.finish(ticket, doc)
        require("review" not in n.ready(), "unaccepted correction unlocked review")
        n.review("document", ticket["revision"], True, "Document prepared for independent review")
        require(n.ready() == ["review"], "accepted document did not unlock review")
        joins.append(ticket["revision"])
        review = assign("review", "first" if round_number == 1 else "replacement")
        artifact = f"source-{round_number}.json"
        (directory / artifact).write_text(json.dumps(source))
        packet = build_handoff(n.handoff("review"), directory, [artifact])
        expected_digest = packet["digest"]
        archive = directory / f"handoff-{round_number}.json"
        archive.write_text(json.dumps(packet))
        record("review_packet", {"digest": expected_digest, "revision": review["revision"]})

        def unpack():
            handoff, files = open_handoff(json.loads(archive.read_text()), digest=expected_digest)
            require(handoff == n.handoff("review"), "stale review")
            return {"source": json.loads(files[artifact]), "criteria": handoff["criteria"],
                    "document": handoff["dependencies"]["document"]["result"],
                    "revision": handoff["revision"]}

        request = unpack()
        if round_number == 1:
            killed_exit = interrupt_review(request)
            record("review_interrupted", {"exit": killed_exit})
            now += 61
            n = reopen()
            require("review" in n.recover(), "lease not recovered")
            old = review
            review = assign("review", "replacement")
            try:
                n.finish(old, {"score": 4})
            except Error as exc:
                record('late_rejected', {'reason': str(exc)})
                late_rejected = True
            else:
                raise RuntimeError("late reviewer wrote")
            request = unpack()

        decision = blind_review(request)
        require(decision == {"score": 4, "price": (950 if round_number == 1 else 850),
                             "revision": review["revision"], "errors": []}, "incorrect verdict")
        accept(review, decision)
        prices.append(decision["price"])
        if round_number == 1:
            before = {b: n.status(b) for b in [*BRANCHES, "document", "review"]}
            n.change("research", {"competitors": [850, 1050]})
            for task in ("research", "document", "review"):
                state = n.status(task)
                require(state["revision"] > before[task]["revision"] and state["state"] != "accepted",
                        "stale acceptance")
            require(n.ready() == ["research"], "wrong recomputation scope")
            accept(*branch("research"))

    unchanged = [b for b in BRANCHES if n.status(b) == before[b]]
    require(unchanged == ["analysis", "design"], "unrelated branch changed")
    current = reopen().status("review")
    require(current["state"] == "accepted" and current["result"] == decision and not n.ready(),
            "missing final decision")
    return {"prices": prices, "current": current["result"], "wrong": wrong,
            "late_rejected": late_rejected, "killed_exit": killed_exit, "barrier": sorted(arrivals),
            "unchanged": unchanged, "digests": {b: digest(before[b]["result"]) for b in unchanged},
            "joins": len(set(joins)), "assignments": assignments,
            "elapsed_seconds": time.monotonic() - start}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    if args.directory:
        report = run(args.directory)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            report = run(Path(tmp))
    print(json.dumps(report, indent=2))
