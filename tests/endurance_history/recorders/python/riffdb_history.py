# req: END-016
"""The Python worker's client history recorder.

Writes the history format `riffdb.multi-node-endurance-history/v1` that the
Rust oracle in `riffdb_testkit_server::history` checks. Every language
recorder reads CLOCK_MONOTONIC, so intervals from different workers on one
load machine compare directly. Records are appended in order time (return
time for an operation); the return time is read under the lock that orders
the file.
"""

import hashlib
import json
import os
import threading
import time

SCHEMA = "riffdb.multi-node-endurance-history/v1"
CLOCK = "linux-clock-monotonic-ns"
MAX_LINE_BYTES = 1 << 20

_ORDER_FIELDS = {
    "write": "return_ns",
    "read": "return_ns",
    "probe": "return_ns",
    "fault": "injected_ns",
    "recovered": "recovered_ns",
    "checkpoint": "reached_ns",
    "effect": "at_ns",
    "consumer_position": "at_ns",
    "saga": "at_ns",
    "replication_refusal": "at_ns",
    "projection_status": "at_ns",
    "fence": "observed_ns",
    "promotion": "observed_ns",
    "migration": "prepared_ns",
    "lookup": "return_ns",
    "step": "ended_ns",
}


def clock_anchor():
    """The shared monotonic clock and the wall clock read together: the wall
    reading paired with the midpoint of two monotonic readings around it."""
    before = monotonic_ns()
    unix = time.time_ns()
    after = monotonic_ns()
    return {"monotonic_ns": before + (after - before) // 2, "unix_ns": unix}


def monotonic_ns():
    """Nanoseconds of CLOCK_MONOTONIC, the clock every recorder shares."""
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


def digest(data):
    """Lowercase hex SHA-256 of bytes or text."""
    if isinstance(data, str):
        data = data.encode()
    return hashlib.sha256(data).hexdigest()


class Recorder:
    """Appends one worker's records to a new history file."""

    def __init__(self, path, worker, language="python"):
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        self._out = os.fdopen(fd, "w", encoding="utf-8")
        self._lock = threading.Lock()
        self._last_order = 0
        self._line({"kind": "header", "schema": SCHEMA, "worker": worker,
                    "language": language, "clock": CLOCK,
                    "anchor": clock_anchor()})

    def finish(self, build):
        """Records an operation that has just returned; `build(return_ns)`
        returns the record."""
        with self._lock:
            returned = max(monotonic_ns(), self._last_order)
            self._append(build(returned))

    def record(self, record):
        """Records a record whose times the caller already took."""
        with self._lock:
            self._append(record)

    def flush(self):
        with self._lock:
            self._out.flush()
            os.fdatasync(self._out.fileno())

    def close(self):
        self.flush()
        self._out.close()

    def _append(self, record):
        kind = record.get("kind")
        if kind is None or kind == "header":
            raise ValueError("a record needs a kind other than header")
        field = _ORDER_FIELDS.get(kind)
        if field is not None:
            order = record[field]
            if order < self._last_order:
                raise ValueError("record is out of order-time order")
            self._last_order = order
        self._line(record)

    def _line(self, record):
        line = json.dumps(record, separators=(",", ":"))
        if len(line) + 1 > MAX_LINE_BYTES:
            raise ValueError("record exceeds the line bound")
        self._out.write(line + "\n")
