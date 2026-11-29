# req: END-016
"""Writes a scripted history with the Python recorder: a failed append, an
acknowledged append, and an available read of it."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from riffdb_history import Recorder, digest, monotonic_ns  # noqa: E402

LANG = "python"


def operation():
    """Stands in for a client call; returns once at least 1 us has passed so
    the sample is inside the latency histogram's range."""
    start = monotonic_ns()
    invoke = start
    while monotonic_ns() < start + 1_000:
        pass
    return invoke


def write(op, element, result, extra):
    def build(returned):
        record = {
            "kind": "write", "op": op, "attempt": 0, "invoke_ns": invoke,
            "return_ns": returned, "node": "primary",
            "database": f"selftest-{LANG}", "key": f"{LANG}-k",
            "element": element, "idempotency_key": f"{LANG}-{op}",
            "input_digest": digest(element), "result": result, "error": None,
            "commit_sequence": None, "incarnation": None,
            "contract_version": None, "replayed": False,
            "outcome_digest": None, "position": None,
        }
        record.update(extra)
        return record
    invoke = operation()
    return build


def main(path):
    recorder = Recorder(path, f"{LANG}-selftest", LANG)
    recorder.finish(write(f"{LANG}-w1", f"{LANG}-e1", "failed",
                          {"error": "RDB-COMMAND-0102"}))
    recorder.finish(write(f"{LANG}-w2", f"{LANG}-e2", "ok", {
        "commit_sequence": 1, "incarnation": 1, "contract_version": 1,
        "outcome_digest": digest(f"{LANG}-outcome"), "position": 1,
    }))
    invoke = operation()
    recorder.finish(lambda returned: {
        "kind": "read", "op": f"{LANG}-r1", "attempt": 0, "invoke_ns": invoke,
        "return_ns": returned, "node": "follower",
        "database": f"selftest-{LANG}", "key": f"{LANG}-k",
        "policy": "available", "token_sequence": None, "result": "ok",
        "error": None, "snapshot": 1, "contract_version": 1, "length": 1,
        "window": 256, "tail": [{"position": 1, "element": f"{LANG}-e2"}],
    })
    recorder.close()


if __name__ == "__main__":
    main(sys.argv[1])
