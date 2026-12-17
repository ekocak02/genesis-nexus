"""Operate the local Nexus ledger from a trusted host."""

import argparse
import json
import math
import sqlite3
import sys

from . import __version__, effects, mail
from .core import Nexus, identifier, validate_task_specs, validate_ticket


def _reject_nonfinite(value):
    raise ValueError(f"nonfinite JSON number {value}")


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        _reject_nonfinite(value)
    return number


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _parse_json(value, expected_type, label, validate=None):
    try:
        decoded = json.loads(
            value, object_pairs_hook=_unique_object,
            parse_constant=_reject_nonfinite, parse_float=_finite_float,
        )
        if not isinstance(decoded, expected_type):
            raise ValueError(f"expected a JSON {label}")
        if validate is not None:
            validate(decoded)
    except (ValueError, RecursionError) as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    return decoded


def _object(value):
    return _parse_json(value, dict, "object")


def _tasks(value):
    return _parse_json(value, list, "array", validate_task_specs)


def _ticket(value):
    return _parse_json(value, dict, "object", validate_ticket)


def _validate_message(payload):
    if "reply_to" in payload:
        identifier(payload["reply_to"])


def _message(value):
    return _parse_json(value, dict, "object", _validate_message)


def _parser():
    parser = argparse.ArgumentParser(
        prog="genesis-nexus",
        description="Operate a local Nexus project from a trusted host. Results are JSON.",
        allow_abbrev=False,
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--db", required=True, metavar="PATH", help="Project SQLite database.")
    parser.add_argument("--project", required=True, metavar="ID", help="Project ID bound to the database.")
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name, help_text, execute):
        subparser = commands.add_parser(name, help=help_text, description=help_text, allow_abbrev=False)
        subparser.set_defaults(execute=execute)
        return subparser

    register = command("register", "Register a participant and its capabilities.", lambda n, a: n.register(
        a.owner, a.capabilities, verified=a.verified, capacity=a.capacity,
    ))
    register.add_argument("owner")
    register.add_argument("capabilities", nargs="*", metavar="CAPABILITY")
    register.add_argument("--verified", action="store_true", help="Confirm the capabilities as the host.")
    register.add_argument("--capacity", type=int, default=1)

    availability = command("set-available", "Update a participant's availability.", lambda n, a: n.set_available(
        a.owner, a.availability == "available", a.reason,
    ))
    availability.add_argument("owner")
    availability.add_argument("availability", choices=("available", "unavailable"))
    availability.add_argument("reason")

    plan = command("plan", "Add a validated task graph.", lambda n, a: n.plan(a.tasks))
    plan.add_argument("tasks", type=_tasks, metavar="TASKS_JSON")
    command("ready", "List tasks that can be assigned.", lambda n, a: n.ready())

    claim = command("claim", "Assign a task and print its ticket.", lambda n, a: n.claim(a.task, a.owner, ttl=a.ttl))
    claim.add_argument("task")
    claim.add_argument("owner")
    claim.add_argument("--ttl", type=float, default=60, metavar="SECONDS")

    renew = command("renew", "Extend the lease on a current ticket.", lambda n, a: n.renew(a.ticket, ttl=a.ttl))
    renew.add_argument("ticket", type=_ticket, metavar="TICKET_JSON")
    renew.add_argument("--ttl", type=float, default=60, metavar="SECONDS")

    release = command("release", "Release an assignment for a possible retry.", lambda n, a: n.release(a.ticket, a.reason))
    release.add_argument("ticket", type=_ticket, metavar="TICKET_JSON")
    release.add_argument("reason")

    finish = command("finish", "Submit a result for host review.", lambda n, a: n.finish(a.ticket, a.result))
    finish.add_argument("ticket", type=_ticket, metavar="TICKET_JSON")
    finish.add_argument("result", type=_object, metavar="RESULT_JSON")

    review = command("review", "Accept or reject a submitted revision.", lambda n, a: n.review(
        a.task, a.revision, a.decision == "accept", a.reason,
    ))
    review.add_argument("task")
    review.add_argument("revision", type=int)
    review.add_argument("decision", choices=("accept", "reject"))
    review.add_argument("reason")

    command("cancel", "Cancel a task.", lambda n, a: n.cancel(a.task)).add_argument("task")
    change = command("change", "Replace task inputs and invalidate dependent revisions.", lambda n, a: n.change(a.task, a.inputs))
    change.add_argument("task")
    change.add_argument("inputs", type=_object, metavar="INPUTS_JSON")

    command("status", "Show the current task, blocker, and next action.", lambda n, a: n.status(a.task)).add_argument("task")
    command("history", "Read ledger events.", lambda n, a: n.history())
    command("handoff", "Print the current handoff payload.", lambda n, a: n.handoff(a.task)).add_argument("task")
    command("recover", "Sweep expired leases and report the affected tasks.", lambda n, a: n.recover())

    send = command("send", "Queue a message under a current ticket.", lambda n, a: mail.send(
        n, a.ticket, a.recipient, a.payload, a.mid,
    ))
    send.add_argument("ticket", type=_ticket, metavar="TICKET_JSON")
    send.add_argument("recipient")
    send.add_argument("mid")
    send.add_argument("payload", type=_message, metavar="PAYLOAD_JSON")

    command("drain", "Deliver queued messages and record acknowledgments.", lambda n, a: mail.drain(
        n, a.recipient,
    )).add_argument("recipient")
    consume = command("consume", "Consume a delivered message once.", lambda n, a: mail.consume(n, a.recipient, a.mid))
    consume.add_argument("recipient")
    consume.add_argument("mid")
    command("mail-status", "Show a message's delivery and consumption state.", lambda n, a: mail.status(
        n, a.mid,
    )).add_argument("mid")

    begin = command("begin-effect", "Record an effect intent and print its stable key.", lambda n, a: effects.begin(
        n, a.ticket, a.operation, a.payload,
    ))
    begin.add_argument("ticket", type=_ticket, metavar="TICKET_JSON")
    begin.add_argument("operation")
    begin.add_argument("payload", type=_object, metavar="PAYLOAD_JSON")
    command("effects", "Inspect effect intents and receipts for a task.", lambda n, a: effects.inspect(
        n, a.task,
    )).add_argument("task")
    return parser


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        result = args.execute(Nexus(args.db, args.project), args)
        output = json.dumps(result, indent=2, sort_keys=True, allow_nan=False)
    except (ValueError, OSError, sqlite3.Error, RecursionError) as error:
        # Keep diagnostics printable under a restrictive terminal locale.
        encoding = sys.stderr.encoding or "utf-8"
        message = str(error).encode(encoding, errors="backslashreplace").decode(encoding)
        print(f"Error: {message}", file=sys.stderr)
        return 1
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
