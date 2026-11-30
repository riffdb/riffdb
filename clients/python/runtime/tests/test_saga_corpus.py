# req: GEN-005, DRV-001
"""ADR-0409: the Python runtime's cell of the shared saga drift corpus."""

from __future__ import annotations

import json
import unittest
from datetime import timedelta
from pathlib import Path

from riffdb_application import (
    InvalidInput,
    ProtocolError,
    decode_saga_start,
    decode_saga_view,
    saga_operation_input,
    saga_wait_millis,
)

CORPUS = (
    Path(__file__).resolve().parents[4]
    / "fixtures/driver/conformance-app/saga-corpus-v1.json"
)


class SagaCorpusTest(unittest.TestCase):
    def test_python_returns_the_shared_saga_corpus_error_classes(self) -> None:
        corpus = json.loads(CORPUS.read_text(encoding="utf-8"))
        self.assertEqual(corpus["schema"], "riffdb.saga-drift-corpus/v1")
        for case in corpus["waits"]:
            try:
                saga_wait_millis(timedelta(milliseconds=case["millis"]))
                observed = "none"
            except InvalidInput:
                observed = "invalid_input"
            self.assertEqual(observed, case["expected_error_class"], case)
        for case in corpus["views"]:
            outcome = {"outcome": "SagaStatus", **corpus["base_view"], **case["overrides"]}
            try:
                observed = "absent" if decode_saga_view(outcome) is None else "none"
            except ProtocolError:
                observed = "invalid_response"
            self.assertEqual(observed, case["expected_error_class"], case)

    def test_python_start_refuses_a_view_of_another_identity(self) -> None:
        # ADR-0409 Amendment 1: a start facade refuses a view that names
        # another contract version or saga plan than its own.
        corpus = json.loads(CORPUS.read_text(encoding="utf-8"))
        start = corpus["start_identity"]
        self.assertTrue(start["views"])
        for case in start["views"]:
            outcome = {"outcome": "SagaStatus", **corpus["base_view"], **case["overrides"]}
            try:
                decode_saga_start(
                    outcome,
                    contract_version=start["contract_version"],
                    plan_hash=start["plan_hash"],
                )
                observed = "none"
            except ProtocolError:
                observed = "invalid_response"
            self.assertEqual(observed, case["expected_error_class"], case)

    def test_saga_requests_use_one_spelling_and_cancel_carries_no_key(self) -> None:
        self.assertEqual(
            saga_operation_input("cancel", "id"),
            {
                "__saga_op": {"kind": "string", "value": "cancel"},
                "saga_id": {"kind": "string", "value": "id"},
            },
        )
        awaited = saga_operation_input("await", "id", timedelta(seconds=30))
        self.assertEqual(awaited["__await_millis"], {"kind": "u64", "value": 30000})
        with self.assertRaises(InvalidInput):
            saga_operation_input("await", "id")
        with self.assertRaises(InvalidInput):
            saga_operation_input("get", "id", timedelta(seconds=1))


if __name__ == "__main__":
    unittest.main()
