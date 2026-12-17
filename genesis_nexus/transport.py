"""Local transport for trusted workers and host-approved artifact snapshots."""

import base64
import hashlib
import hmac
import json
import math
import os
import re
import selectors
import signal
import stat
import subprocess
import time
from contextlib import contextmanager


_CHUNK_SIZE = 16 * 1024
_DIGEST = re.compile(r"[0-9a-f]{64}")
_HANDOFF_FIELDS = {
    "schema", "project", "task", "revision", "capability", "inputs", "criteria",
    "dependencies", "unresolved", "next_action", "digest",
}


def _check_size(limit):
    if type(limit) is not int or limit <= 0:
        raise ValueError("byte limit must be a positive integer")


def _json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("JSON contains a repeated key")
        result[key] = value
    return result


def _bad_number(_):
    raise ValueError("JSON contains a non-finite number")


def _finite_float(raw):
    value = float(raw)
    if not math.isfinite(value):
        _bad_number(raw)
    return value


def _decode_object(data):
    result = json.loads(
        data.decode("utf-8"),
        object_pairs_hook=_json_object,
        parse_constant=_bad_number,
        parse_float=_finite_float,
    )
    if type(result) is not dict:
        raise ValueError("JSON must contain one object")
    return result


def _encode(data, *, sort_keys=False):
    try:
        return json.dumps(
            data, sort_keys=sort_keys, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise ValueError("could not encode JSON object") from exc


def _remaining(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ValueError("worker timed out")
    return remaining


def _exchange(process, request, deadline, max_bytes):
    stdout = bytearray()
    remaining_bytes = max_bytes
    pending = memoryview(request)
    with selectors.DefaultSelector() as selector:
        for stream in (process.stdout, process.stderr):
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, selectors.EVENT_READ)
        os.set_blocking(process.stdin.fileno(), False)
        selector.register(process.stdin, selectors.EVENT_WRITE)
        while selector.get_map():
            for key, events in selector.select(min(60.0, _remaining(deadline))):
                stream = key.fileobj
                if events == selectors.EVENT_WRITE:
                    try:
                        sent = os.write(key.fd, pending[:_CHUNK_SIZE])
                    except BlockingIOError:
                        continue
                    except BrokenPipeError as exc:
                        raise ValueError("worker closed stdin before receiving request") from exc
                    pending = pending[sent:]
                    if not pending:
                        selector.unregister(stream)
                        stream.close()
                else:
                    try:
                        chunk = os.read(key.fd, min(_CHUNK_SIZE, remaining_bytes + 1))
                    except BlockingIOError:
                        continue
                    if not chunk:
                        selector.unregister(stream)
                        stream.close()
                        continue
                    remaining_bytes -= len(chunk)
                    if remaining_bytes < 0:
                        raise ValueError("worker output exceeds byte limit")
                    if stream is process.stdout:
                        stdout.extend(chunk)

    # Observe exit without reaping the process group leader before cleanup.
    while os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
        time.sleep(min(0.01, _remaining(deadline)))
    _remaining(deadline)
    return stdout


def _stop_worker(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except OSError as exc:
        raise ValueError("worker process group could not be stopped") from exc
    finally:
        for stream in (process.stdin, process.stdout, process.stderr):
            stream.close()
        try:
            process.wait(timeout=0.25)
        except subprocess.TimeoutExpired as exc:
            raise ValueError("worker could not be reaped") from exc


def run_json(
    argv: list[str], request: dict, *, timeout: float = 5.0,
    max_bytes: int = 65536, trusted: bool = True, cwd: str | os.PathLike[str] | None = None,
) -> dict:
    """Exchange one JSON object with a trusted command on a POSIX host.

    The host selects argv, trust and cwd. The process runs with local host
    permissions. The byte limit applies to the request and to combined output.
    """
    if trusted is not True:
        raise ValueError("untrusted workers require an external sandbox")
    if not hasattr(os, "waitid") or not hasattr(os, "killpg"):
        raise ValueError("worker transport requires POSIX process group cleanup")
    if (type(argv) is not list or not argv
            or any(type(arg) is not str or "\0" in arg for arg in argv) or not argv[0]):
        raise ValueError("worker command must be a nonempty argument list")
    if type(request) is not dict:
        raise ValueError("worker request must be a JSON object")
    if (type(timeout) not in (int, float) or timeout <= 0
            or (type(timeout) is float and not math.isfinite(timeout))):
        raise ValueError("worker timeout must be positive and finite")
    try:
        duration = float(timeout)
    except OverflowError as exc:
        raise ValueError("worker timeout must be positive and finite") from exc
    _check_size(max_bytes)
    encoded = _encode(request) + b"\n"
    if len(encoded) > max_bytes:
        raise ValueError("worker request exceeds byte limit")
    try:
        if _decode_object(encoded) != request:
            raise ValueError("lossy JSON encoding")
    except (ValueError, RecursionError) as exc:
        raise ValueError("worker request is not valid JSON") from exc

    deadline = time.monotonic() + duration
    try:
        process = subprocess.Popen(
            argv, cwd=cwd, env={"PATH": os.defpath, "LANG": "C.UTF-8"},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            close_fds=True, start_new_session=True,
        )
    except (OSError, TypeError, ValueError) as exc:
        raise ValueError("could not start worker") from exc
    try:
        try:
            output = _exchange(process, encoded, deadline, max_bytes)
        except OSError as exc:
            raise ValueError("worker communication failed") from exc
    finally:
        _stop_worker(process)
    if process.returncode != 0:
        raise ValueError("worker exited unsuccessfully")
    try:
        return _decode_object(output)
    except (ValueError, RecursionError) as exc:
        raise ValueError("worker returned invalid JSON") from exc


def _split_path(name):
    if (type(name) is not str or "\\" in name or "\0" in name or ":" in name):
        raise ValueError("artifact path must be a relative path")
    parts = name.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError("artifact path must be a relative path")
    return parts


@contextmanager
def _directory_at(start_fd, parts):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    current = os.dup(start_fd) if start_fd is not None else os.open("/", flags)
    try:
        for part in parts:
            following = os.open(part, flags, dir_fd=current)
            os.close(current)
            current = following
        yield current
    finally:
        os.close(current)


def _read_artifact(root_fd, parts, limit):
    with _directory_at(root_fd, parts[:-1]) as parent:
        fd = os.open(
            parts[-1], os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=parent,
        )
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            raise ValueError("artifact must be a regular file with one link")
        if before.st_size > limit:
            raise ValueError("artifacts exceed byte limit")
        data = bytearray()
        while chunk := os.read(fd, min(_CHUNK_SIZE, limit + 1 - len(data))):
            data.extend(chunk)
            if len(data) > limit:
                raise ValueError("artifacts exceed byte limit")
        after = os.fstat(fd)
        if (before.st_size != len(data) or before.st_size != after.st_size
                or before.st_mtime_ns != after.st_mtime_ns
                or before.st_ctime_ns != after.st_ctime_ns):
            raise ValueError("artifact changed while reading")
        return data
    finally:
        os.close(fd)


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _valid_digest(value):
    return type(value) is str and _DIGEST.fullmatch(value) is not None


def _payload_digest(mapping):
    return _digest(_encode({k: v for k, v in mapping.items() if k != "digest"}, sort_keys=True))


def _verified_handoff(handoff):
    if (type(handoff) is not dict or set(handoff) != _HANDOFF_FIELDS
            or type(handoff["schema"]) is not int or handoff["schema"] != 1):
        raise ValueError("invalid handoff schema")
    expected = handoff["digest"]
    if not _valid_digest(expected) or not hmac.compare_digest(expected, _payload_digest(handoff)):
        raise ValueError("handoff digest mismatch")
    if handoff["unresolved"] is not False:
        raise ValueError("handoff contains an unresolved effect")
    try:
        return _decode_object(_encode(handoff))
    except (ValueError, RecursionError) as exc:
        raise ValueError("invalid handoff JSON") from exc


def build_handoff(
    handoff: dict, root: str | os.PathLike[str], paths: list[str], *, max_bytes: int = 65536,
) -> dict:
    """Pack selected regular files and a current handoff into one JSON object.

    The host supplies the selection. The byte limit covers the sum of raw
    artifact bytes. Carry the returned digest through a trusted channel.
    """
    _check_size(max_bytes)
    snapshot = _verified_handoff(handoff)
    if type(paths) is not list:
        raise ValueError("artifact paths must be a list")
    selections = {}
    for name in paths:
        parts = _split_path(name)
        if name in selections:
            raise ValueError("artifact path is repeated")
        selections[name] = parts

    if not hasattr(os, "O_NOFOLLOW") or os.open not in os.supports_dir_fd:
        raise ValueError("artifact handoff requires descriptor-relative paths")
    artifacts = {}
    remaining = max_bytes
    try:
        root_path = os.path.abspath(root)
        root_parts = [part for part in root_path.split("/") if part]
        with _directory_at(None, root_parts) as root_fd:
            for name, parts in selections.items():
                data = _read_artifact(root_fd, parts, remaining)
                remaining -= len(data)
                artifacts[name] = {
                    "size": len(data),
                    "sha256": _digest(data),
                    "content": base64.b64encode(data).decode("ascii"),
                }
    except (OSError, TypeError) as exc:
        raise ValueError("could not safely read selected artifacts") from exc
    packet = {"schema": 1, "handoff": snapshot, "artifacts": artifacts}
    packet["digest"] = _payload_digest(packet)
    return packet


def open_handoff(packet: dict, *, digest: str, max_bytes: int = 65536) -> tuple[dict, dict[str, bytes]]:
    """Verify a packet against the digest provided by the host before use."""
    _check_size(max_bytes)
    if (type(packet) is not dict or set(packet) != {"schema", "handoff", "artifacts", "digest"}
            or type(packet["schema"]) is not int or packet["schema"] != 1
            or type(packet["artifacts"]) is not dict):
        raise ValueError("invalid handoff packet schema")
    if (not _valid_digest(digest) or not _valid_digest(packet["digest"])
            or not hmac.compare_digest(digest, packet["digest"])):
        raise ValueError("packet digest mismatch")

    remaining = max_bytes
    for name, entry in packet["artifacts"].items():
        _split_path(name)
        if (type(entry) is not dict or set(entry) != {"size", "sha256", "content"}
                or type(entry["size"]) is not int or entry["size"] < 0
                or not _valid_digest(entry["sha256"]) or type(entry["content"]) is not str):
            raise ValueError("invalid artifact description")
        remaining -= entry["size"]
        if remaining < 0:
            raise ValueError("artifacts exceed byte limit")
        if len(entry["content"]) != 4 * ((entry["size"] + 2) // 3):
            raise ValueError("artifact encoded length mismatch")

    if not hmac.compare_digest(digest, _payload_digest(packet)):
        raise ValueError("packet digest mismatch")
    snapshot = _verified_handoff(packet["handoff"])
    files = {}
    for name, entry in packet["artifacts"].items():
        try:
            data = base64.b64decode(entry["content"], validate=True)
        except ValueError as exc:
            raise ValueError("invalid artifact encoding") from exc
        if (len(data) != entry["size"]
                or base64.b64encode(data).decode("ascii") != entry["content"]
                or not hmac.compare_digest(_digest(data), entry["sha256"])):
            raise ValueError("artifact content mismatch")
        files[name] = data
    return snapshot, files
