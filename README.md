# Genesis Nexus

Genesis Nexus coordinates local tasks through a SQLite ledger. It records task revisions, leases, submissions, reviews, durable messages, and effect receipts. It runs on Python 3.12 or later with standard-library runtime dependencies and works without other Genesis projects or model providers.

A trusted host owns the database and uses the Python API or CLI to verify capabilities, bind assignments, submit results, and review revisions. Workers receive task inputs and return results through the host. Keep the database, tickets, and CLI access in the host's trust boundary. The [participant skill](SKILL.md) describes how an assigned agent uses a handoff and reports a result or review.

## Install from a local wheel

From the source checkout, use a local `uv` matching the build backend (tested with 0.12.19) to build offline. From a Python 3.12+ environment with `pip`, install the wheel by path.

```sh
uv --offline --no-config --no-python-downloads build --wheel
python3 -m pip install --no-index --no-deps dist/genesis_nexus-0.1.0-py3-none-any.whl
genesis-nexus --version
```

The installed `genesis-nexus` and `python3 -m genesis_nexus` accept the same arguments. You can also use `python3 -m genesis_nexus` directly from the source checkout without installation.

## Complete a task from a clean directory

Run this Bash example from the source checkout. Each invocation opens the same database in a new process. The example creates a temporary directory for the ledger and removes it on exit.

```bash
repo=$PWD
(
  set -e
  scratch=$(mktemp -d)
  trap 'rm -rf -- "$scratch"' EXIT
  cd "$scratch"
  nexus() {
    PYTHONPATH="$repo" python3 -B -m genesis_nexus --db demo.sqlite3 --project demo "$@"
  }

  nexus register worker calculate --verified
  nexus plan '[{"id":"total","capability":"calculate","inputs":{"prices":[2,3]},"criteria":"The sum equals 5."}]'
  nexus status total
  ticket=$(nexus claim total worker)
  nexus finish "$ticket" '{"sum":5}'
  revision=$(printf '%s' "$ticket" | python3 -c 'import json, sys; print(json.load(sys.stdin)["revision"])')
  nexus review total "$revision" accept "Checked the sum against the inputs"
  nexus status total
)
```

The final status shows `accepted` and the result `{"sum": 5}`. Successful commands write their JSON result to standard output. Commands without a return value write `null`. Usage errors exit with code 2 and operation errors exit with code 1, both with a diagnostic on standard error. The packaged console entry point is `genesis-nexus`.

## Run the offline RELAY example

```sh
python3 -B -m examples.relay
```

The synthetic run combines local Python participants with a JSON subprocess. It rejects a flawed submission, resumes with a fresh reviewer after interruption, and reopens affected work after a source change. The report shows a final accepted price of 850 TL and identifies the branches whose results were retained. Add `--directory PATH` to retain the ledger and handoff packets in a new or empty directory. See the [RELAY walkthrough](examples/README.md) and the [Python coordination guide](docs/coordination.md).

JSON subprocess transport requires a POSIX host and uses process groups for cleanup. The host chooses a trusted local executable and controls what data it receives. Run untrusted code only with isolation provided by the host environment. The example and test suite target Linux.

## Inspect and recover work

- `status TASK` reports the state, revision, owner, acceptance criteria, eligible participants, remaining attempts, blocker, and next action. `ready` lists pending tasks whose prerequisites are satisfied and whose effects are clear. Check `status TASK` for eligible participants, then claim atomically. `history` shows ledger events, and `handoff TASK` prints the current handoff payload. These inspection commands acquire the writer lock and observe time, which can persist a clock update and invalidate leases. See the [polling guidance](docs/coordination.md#inspection-and-polling).
- `release TICKET_JSON REASON` releases a current assignment. `recover` explicitly sweeps expired leases. A replacement claim receives a new ticket, and a delayed submission using the previous ticket fails even when the participant ID is the same.
- `send TICKET_JSON RECIPIENT MESSAGE_ID PAYLOAD_JSON` queues a message. `drain RECIPIENT` delivers messages and records acknowledgments. `mail-status MESSAGE_ID` shows delivery, acknowledgment, and consumption, while `consume RECIPIENT MESSAGE_ID` returns the delivered payload once.
- `begin-effect TICKET_JSON OPERATION PAYLOAD_JSON` records an intent and returns its stable key. `effects TASK` shows the recorded intent and evidence. An unresolved effect blocks further task progress and appears in `status`. The trusted host uses `genesis_nexus.effects.resolve(nexus, key, receipt, verify)` after verifying success at the target. It can use `effects.void(nexus, key, proof, verify)` when the target proves the operation never took effect and cannot take effect later. The CLI records and inspects intents without performing the external operation. An exactly-once external outcome depends on the target's idempotency and verification guarantees. Uncertain outcomes stay blocked for reconciliation.

Use `python3 -m genesis_nexus --help` for available commands.

## Test

```sh
python3 -B -m unittest discover -s tests -v
```

The [CI workflow](.github/workflows/test.yml) exercises the standalone source checkout on Linux with Python 3.12 and 3.13. After tool setup it builds the package offline, checks that the source distribution produces the same wheel, and verifies the installed CLI in a temporary environment outside the checkout.
