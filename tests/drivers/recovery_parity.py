#!/usr/bin/env python3
# req: DRV-001, DRV-012, PYD-012
"""Uncertain-command recovery is the same on every language runner.

`./scripts/driver-conformance --all-languages --remote` drives the Rust, Go,
TypeScript, Python, Python driver-socket, and CLI runners through one severing
TLS proxy in front of a real `riffdbd`, twice:

- stored: the reply is severed once and the server stays reachable. The
  runner must return the stored outcome as the command's own result, and a
  different request under the same key must be refused as idempotency-key
  reuse, never answered with the first request's outcome.
- unknown: the reply is severed and the proxy then refuses every connection,
  so the recovery call cannot reach the server. The runner must report an
  unknown outcome, and the same-key retry must be deduplicated.

Each runner writes one report per mode. This check reads all of them and
fails unless every runner reported exactly the expected observation.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile

SURFACES = ("rust", "go", "typescript", "python", "python-socket", "cli")

EXPECTED = {
    "stored": {
        "schema": "riffdb.driver-conformance-fault/v1",
        "fault": "stored_outcome",
        "recovered": True,
        "replayed": True,
        "key_reuse_refused": True,
    },
    "uncertain": {
        "schema": "riffdb.driver-conformance-fault/v1",
        "fault": "outcome_unknown",
        "uncertain": True,
        "replayed": True,
    },
}


def uncertain_command_recovery_is_equal_across_language_runners(
    reports_dir: Path,
) -> list[str]:
    """Returns every way the runners' recovery reports differ from the one
    expected observation; an empty list means all runners recovered equally."""
    failures: list[str] = []
    for mode, expected in EXPECTED.items():
        for surface in SURFACES:
            report = reports_dir / f"{surface}-{mode}.json"
            try:
                observed = json.loads(report.read_text(encoding="utf-8"))
            except FileNotFoundError:
                failures.append(f"{surface} wrote no {mode} recovery report")
                continue
            except json.JSONDecodeError:
                failures.append(f"{surface} wrote an unreadable {mode} recovery report")
                continue
            if observed != expected:
                failures.append(
                    f"{surface} {mode} recovery differs: expected "
                    f"{json.dumps(expected, sort_keys=True)}, observed "
                    f"{json.dumps(observed, sort_keys=True)}"
                )
    return failures


def self_test() -> int:
    with tempfile.TemporaryDirectory(prefix="rdb-recovery-parity-") as directory:
        reports = Path(directory)
        for mode, expected in EXPECTED.items():
            for surface in SURFACES:
                (reports / f"{surface}-{mode}.json").write_text(
                    json.dumps(expected), encoding="utf-8"
                )
        if uncertain_command_recovery_is_equal_across_language_runners(reports):
            print("recovery parity self-test rejected equal reports", file=sys.stderr)
            return 1
        # One runner that fell back to an unknown outcome where the others
        # returned the stored outcome must fail the check.
        (reports / "go-stored.json").write_text(
            json.dumps(EXPECTED["uncertain"]), encoding="utf-8"
        )
        (reports / "python-uncertain.json").unlink()
        failures = uncertain_command_recovery_is_equal_across_language_runners(reports)
        if len(failures) != 2:
            print(
                f"recovery parity self-test expected two failures, got {failures}",
                file=sys.stderr,
            )
            return 1
    print("recovery parity self-test passed.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--reports-dir", type=Path)
    group.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        return self_test()
    failures = uncertain_command_recovery_is_equal_across_language_runners(args.reports_dir)
    for failure in failures:
        print(failure, file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
