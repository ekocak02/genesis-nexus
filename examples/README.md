# Offline RELAY

From the repository root run `python3 -B -m examples.relay`. Add
`--directory PATH` to retain the SQLite history, source snapshots and
handoff packets in a new or empty directory. With the package installed
you can also run the absolute path to `relay.py` from another directory.
Keep `relay_worker.py` next to it.

This synthetic exercise makes no network or model calls. Two in-process
branches rendezvous at a barrier. A JSON subprocess computes market data.
The host accepts a document for inspection and uses the independent
review task as the final decision. The first submission (951 TL) fails a
blind price check. The host records its rejection and reassigns the document.
Only the accepted correction unlocks the independent review. The first reviewer of the correct document is
killed after reading the input. The host advances the test clock 61 seconds,
reopens the database and assigns a replacement. A late write must fail.

The host reads the archived packet using its separately retained digest
and checks the revision, criteria and dependency against the current task.
A fresh process receives only the source, document, revision and criteria.
The reviewer checks market data, margin, headline and evidence independently.
The accepted 950 TL decision is invalidated by the source change. Only
research, document and review run again, ending at 850 TL.

Workers here are trusted local programs. The clean working directory and
restricted input illustrate context selection, not OS-level isolation.
The interrupted and replacement reviewers use the same deterministic
code under different registered identities. No delivery or live provider
comparison takes place.
