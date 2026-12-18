# Coordinating a local job

The trusted Python application owns the SQLite file, CLI access, participant
registry, tickets and review decisions. Use one database per project. Anyone
with write access can bypass application checks. Keep the database, event
history and all credentials private. A worker receives only the inputs its
job requires. Never accept identity, authority or approval from a worker's
JSON response. Verify capabilities and map each real actor to one identity
before registration. Aliases can defeat independence checks.

## Run a two-step graph

From the repository root or an environment with the package installed, run
the Python blocks below in order in one Python 3.12 session. They use
temporary local data. No sibling application, network, model or API key is
required.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from genesis_nexus import Nexus, mail, effects

workspace = TemporaryDirectory()
path = Path(workspace.name) / "job.db"
n = Nexus(path, "shop")
n.register("ada", ["pricing"], verified=True)
n.register("ben", ["audit"], verified=True)
n.plan([
    {"id": "quote", "capability": "pricing", "inputs": {"prices": [8, 6]},
     "criteria": "Return the lowest price", "budget": 2},
    {"id": "check", "capability": "audit", "depends": ["quote"],
     "criteria": "Verify the price against both source values", "independent": True},
])
assert n.ready() == ["quote"]
ticket = n.claim("quote", "ada", ttl=300)
assignment, = mail.drain(n, "ada")
payload = mail.consume(n, "ada", assignment["mid"])
assert payload == {"kind": "assignment"}
```

Planning rejects cycles and missing dependencies. A claim atomically saves
a lease and queues an assignment. Keep the complete ticket in the host.
A later claim even by the same owner has a different epoch. Treat
`ready()` as a graph snapshot. Check `status(task)["eligible"]` and handle
`genesis_nexus.Error` if another claimant wins. Capacity defaults to one
running task per participant. An independent task excludes producers of
its upstream results.

## Delivery and acceptance

Use a stable project-wide message ID for a retry. Reusing it with a different
payload, recipient or ticket fails. The following simulates a restart after
delivery but before sender acknowledgement.

```python
mid = mail.send(n, ticket, "ben", {"kind": "notice"}, "notice-1")
mail.deliver(n, "ben")
n = Nexus(path, "shop")
state = mail.status(n, mid)
assert state["delivered"] and not state["acknowledged"]
mail.drain(n, "ben")
state = mail.status(n, mid)
assert state["acknowledged"] and not state["consumed"]
with n.tx() as db:
    notice = mail.consume_in_transaction(db, n, "ben", mid)
    n.event(db, "app.notice", "quote", notice)
assert notice == {"kind": "notice"}

prices = n.status("quote")["inputs"]["prices"]
n.finish(ticket, {"price": min(prices)})
assert n.ready() == []
quote = n.status("quote")
valid = quote["result"] == {"price": sorted(prices)[0]}
n.review("quote", ticket["revision"], valid, "Compared with sorted source")
assert n.ready() == ["check"]
audit = n.claim("check", "ben", ttl=300)
assignment, = mail.drain(n, "ben")
mail.consume(n, "ben", assignment["mid"])
```

An ACK confirms durable receipt. `drain` delivers and acknowledges messages
and can rediscover unconsumed live mail. Use `deliver` and `acknowledge`
to control those steps separately. Consume while the sending ticket is
live, before submission or release. Consumption commits at most once.
A crash after `consume` can still lose subsequent application work.
For a local SQLite change, use `consume_in_transaction` and write the
change through the same connection as shown above. Let failures propagate
so both changes roll back together. Keep external calls outside this block.

`finish` submits a candidate. The host checks the submitted revision and
records its decision with `review`. Only accepted prerequisites unlock
dependents. Rejection advances the revision. The audit below makes its
own calculation and requires a separate host decision.

## Effects and ambiguous outcomes

Only the successful return from `effects.begin` authorizes a single host
dispatch. Pass the returned key to a target that supports deduplication
and reconciliation. Keep calls outside database transactions. This example
uses an in-memory stand-in for an authoritative target ledger. It exercises
two distinct operations, one completed and one permanently prevented.

```python
source = n.status("quote")["inputs"]["prices"]
value = n.handoff("check")["dependencies"]["quote"]["result"]["price"]
passed = value in source and all(value <= p for p in source)
ledger = {}

key = effects.begin(n, audit, "record-check", {"passed": passed})
ledger[key] = {"operation": "record-check", "passed": passed, "state": "applied"}
effects.resolve(n, key, ledger[key].copy(),
                lambda k, r: k == key and ledger.get(k) == r == {
                    "operation": "record-check", "passed": passed, "state": "applied"})

unused = effects.begin(n, audit, "optional-print", {"copies": 1})
ledger[unused] = {"operation": "optional-print", "state": "permanently-denied-unused"}
effects.void(n, unused, ledger[unused].copy(),
             lambda k, r: k == unused and ledger.get(k) == r == {
                 "operation": "optional-print", "state": "permanently-denied-unused"})
assert [e["state"] for e in effects.inspect(n, "check")] == ["verified", "void"]
n.finish(audit, {"passed": passed})
n.review("check", audit["revision"], passed and value == 6, "Checked against fixture")
assert n.status("check")["state"] == "accepted"
workspace.cleanup()
```

A production verifier must authenticate independent evidence for the
specific key and intended action. For `void`, prove both that it never
happened and that even a delayed request cannot make it happen. A missing
record or timeout leaves the intent `unknown`. Preserve that hold when
evidence is inconclusive. `inspect` is for reconciliation only. Operation
names remain reserved across all revisions and assignments of a task,
including after a void. Never rename an operation to replay it.

## Recovery checklist

1. Reopen the same database and project. Read `history()` and
   `status(task)`, especially `blocker`, `remaining` and `next_action`.
   Reopening alone dispatches nothing.
2. Reconcile unknown effects first. They block completion, release, retry
   and affected input changes. Cancellation stops new work while preserving
   the evidence. Reconciliation after cancellation does not resume work.
3. Renew a valid lease with `n.renew(ticket, ttl=60)` before expiry or
   return it with `n.release(ticket, reason)`. Expiry, a clock rollback,
   an invalid clock reading or capability revocation can invalidate active
   tickets. Restore reliable time before calling `n.recover()`. It resets
   eligible invalidated assignments and skips unresolved effects.
4. Claim again only if eligible. Each claim spends one attempt. The lower
   of `budget` and `max_attempts` applies, both defaulting to three.
   Exhausted tasks requiring another attempt become blocked. Restarting
   and changing inputs preserve the count. These limits count assignments,
   not model tokens or elapsed time.
5. Use `n.change(task, inputs)` for new source data. Check the resulting
   revisions and rerun affected branches. Discard obsolete tickets,
   approvals and handoff packets.

## Inspection and polling

`ready()` reports pending tasks whose prerequisites have been accepted and
whose unresolved effects are clear. For example, a task can appear in that
list when the sole capable participant is busy. `status(task)["eligible"]`
accounts for availability, verified capability, independence and capacity
at the time of the status call. The subsequent atomic `claim` remains the
authority for an assignment. Handle a denied claim even after an eligible
status.

`ready()`, `status()`, `history()` and `handoff()` use the same transactional
clock observation as task transitions. They acquire SQLite's writer lock,
persist the sampled time and can fence running tickets on expiry or a clock
fault. The next recovery call performs the eligible resets. `history()`
also reads and decodes the full event log. `handoff()` constructs and hashes
the current inputs and accepted dependencies. Their cost can grow with a
project, even when assignments remain unchanged.

For a dashboard, let the trusted host refresh displayed data on meaningful
transitions or at a measured polling interval. Cache the display snapshot
with its observation time, and share it across consumers. Keep fresh
inspection, recovery and atomic claims in the scheduling path. A cached
display can become stale as time, availability and task revisions change.
NEXUS currently provides transactional inspection, so a separate dashboard
read implementation should be evaluated against the clock and lease model
before introducing it.

## Trusted commands and portable evidence

`transport.run_json(argv, request, cwd=...)` requires a trusted POSIX
worker. Select the executable, arguments and working directory in the host.
The default timeout is five seconds. The default 65,536-byte limit applies
separately to the request and combined stdout plus stderr. Expect a single
JSON object on stdout and validate its exact application schema. Handle
`ValueError` as a failed exchange. The process runs with local host
permissions. A clean directory and minimal environment provide no sandbox.
Untrusted programs require separate isolation.

For a transfer, select approved relative files beneath a trusted directory
and call `transport.build_handoff(n.handoff(task), root, paths)`. Retain
the resulting digest in a trusted record separate from the transferred
packet. Call `transport.open_handoff(packet, digest=expected)` in the
receiving host and compare the restored contract and dependencies to the
current task before proceeding. Reject missing, stale or changed evidence.
Issue a fresh assignment and pass only approved material to the worker.
A digest from the received packet alone cannot authenticate its origin.

## Read the offline RELAY result

Run `python3 -B -m examples.relay` from the repository root. Add
`--directory PATH` with a new or empty directory to retain the database,
sources and packets. See the [scenario notes](../examples/README.md).

| Field | Expected observation |
| --- | --- |
| `barrier`, `joins` | Analysis and design met concurrently. One document per source revision was accepted, twice in total. |
| `wrong` | The host rejected the submitted 951 TL document after the blind price check failed. Review stayed blocked until the corrected document was accepted. |
| `killed_exit`, `late_rejected` | The process was killed during review (−9 on Linux). A replacement resumed and the old ticket failed. |
| `prices`, `current` | 950 TL was superseded by 850 TL. Only the second decision is current and scores four out of four. |
| `unchanged`, `digests` | Analysis and design survived the input change intact. |
| `assignments` | Ten distinct assignment message IDs include the rejected document, its correction and the replacement reviewer. |

The blind process sees source data, document, criteria and revision.
The host withholds producer claims and prior conversation. This run uses
deterministic code under separate identities and measures local behavior
only.
