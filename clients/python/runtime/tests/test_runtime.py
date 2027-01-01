from __future__ import annotations

import json
import pickle
import unittest
from dataclasses import dataclass, field
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from riffdb_application import (
    ApplicationErrorCode,
    AsyncApplicationTransport,
    AttemptBudget,
    BearerCredential,
    CallMetadata,
    CommandBatchOptions,
    DatabaseAlias,
    InvalidInput,
    Money,
    Patch,
    ProtocolError,
    QueryConsistency,
    QueryOptions,
    RiffDate,
    RiffDbApplicationError,
    SyncApplicationTransport,
    Timestamp,
    TypedCommandResult,
    VectorModelVersionSummary,
    VectorStaleEntities,
    VerifiedTlsConfig,
    WorkflowSuccessorRevision,
    _native,
    _translate_native,
    _validate_batch,
    _vector_inspection_result,
)
from riffdb_application._binding import (
    canonical_value_encoded_length,
    decode_record,
    decode_variant,
    encode_reactive_record,
    encode_record,
    encode_value,
)


@dataclass(kw_only=True)
class DefaultedSearchParams:
    offset: Annotated[int, "u64"] | None = field(default=None, metadata={"omit_none": True})
    optional_filter: str | None = None


class QueryParameterDefaultsTests(unittest.TestCase):
    def test_only_omits_none_for_nonnullable_defaults(self) -> None:
        self.assertEqual(encode_record(DefaultedSearchParams()), {"optional_filter": {"kind": "null"}})
        self.assertEqual(encode_record(DefaultedSearchParams(offset=0))["offset"], {"kind": "u64", "value": 0})


class QueryConsistencyTests(unittest.TestCase):
    def test_admission_head_is_one_closed_value(self) -> None:
        options = QueryOptions(consistency=QueryConsistency.ADMISSION_HEAD)
        self.assertEqual(options.consistency, "admission_head")


@dataclass(frozen=True, slots=True)
class Values:
    signed: Annotated[int, "i64"]
    unsigned: Annotated[int, "u64"]
    identifier: UUID
    amount: Decimal
    money: Money
    when: Timestamp
    day: RiffDate
    payload: bytes
    embedding: Annotated[tuple[float, ...], "vector<4>"]


class ReactiveState(StrEnum):
    OPEN = "Open"


@dataclass(frozen=True, slots=True)
class ReactiveParameters:
    amount: Decimal
    state: ReactiveState


@dataclass(frozen=True, slots=True)
class NestedOutcomeRecord:
    outcome: str
    count: Annotated[int, "i64"]


@dataclass(frozen=True, slots=True, kw_only=True)
class CamelFindItemsParams:
    org_id: UUID = field(metadata={"wire": "orgId"})
    item_limit: Annotated[int, "u64"] | None = field(
        default=None, metadata={"wire": "itemLimit"}
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class CamelItemRow:
    item_id: UUID = field(metadata={"wire": "itemId"})
    item_title: str = field(metadata={"wire": "itemTitle"})


@dataclass(frozen=True, slots=True, kw_only=True)
class CamelFindItemsFound:
    item_rows: tuple[CamelItemRow, ...] = field(metadata={"wire": "itemRows"})
    outcome: Literal["Found"] = field(default="Found", init=False)


class RuntimeTests(unittest.TestCase):
    def test_canonical_value_length_matches_nested_document_shape(self) -> None:
        value = {"kind": "record", "value": {"context": {"kind": "bytes", "value": "00010203"}}}
        self.assertEqual(canonical_value_encoded_length(value), 6 + 4 + 6 + 4)
        with self.assertRaises(ValueError):
            canonical_value_encoded_length({"kind": "peer-kind"})

    def test_vector_inspection_results_are_closed_and_cursor_bytes_are_exact(self) -> None:
        summary = _vector_inspection_result(
            {
                "kind": "model_version_summary",
                "current_count": 7,
                "outdated_count": 2,
            }
        )
        self.assertEqual(summary.value, VectorModelVersionSummary(7, 2))
        page = _vector_inspection_result(
            {
                "kind": "stale_entities",
                "items": [
                    {
                        "entity_key": "0001ff",
                        "newest_source_write": 9,
                        "embedding_write": None,
                    }
                ],
                "next_cursor": "0102",
                "observed_frontier": 11,
            }
        )
        self.assertIsInstance(page.value, VectorStaleEntities)
        self.assertEqual(page.next_cursor, b"\x01\x02")
        self.assertEqual(page.value.items[0].entity_key, b"\x00\x01\xff")
        with self.assertRaises(ProtocolError):
            _vector_inspection_result(
                {
                    "kind": "staleness_summary",
                    "total_entities": 1,
                    "stale_count": 0,
                    "stale_entity_count_threshold": 1,
                    "slo_breached": False,
                    "peer_extension": "must-not-be-accepted",
                }
            )
        with self.assertRaises(ProtocolError):
            _vector_inspection_result(
                {
                    "kind": "staleness_summary",
                    "total_entities": True,
                    "stale_count": 0,
                    "stale_entity_count_threshold": 1,
                    "slo_breached": False,
                }
            )
        with self.assertRaises(ProtocolError):
            _vector_inspection_result(
                {
                    "kind": "model_version_summary",
                    "current_count": "7",
                    "outdated_count": 2,
                }
            )

    def test_generated_value_encoder_supports_exact_partition_types(self) -> None:
        identifier = UUID(int=7)
        self.assertEqual(encode_value(identifier, UUID), {"kind": "uuid", "value": str(identifier)})

    def test_typed_command_mapping_preserves_workflow_revision_evidence(self) -> None:
        revision = WorkflowSuccessorRevision(binding="work", revision=8)
        result = TypedCommandResult(
            outcome={"outcome": "Claimed"},
            commit_sequence=7,
            contract_version=1,
            plan_hash="11" * 32,
            replayed=False,
            workflow_revisions=(revision,),
        )

        mapped = result._map_outcome(lambda value: value["outcome"])

        self.assertEqual(mapped.outcome, "Claimed")
        self.assertEqual(mapped.workflow_revisions, (revision,))

    def test_exact_values_cross_the_private_dto_without_float_or_range_loss(self) -> None:
        value = Values(
            signed=-(2**63),
            unsigned=2**64 - 1,
            identifier=UUID("018f47f0-6dc7-7000-8000-000000000001"),
            amount=Decimal("-12345678901234567890.00100"),
            money=Money("USD", Decimal("0.01")),
            when=Timestamp(-(2**63), 999_999_999),
            day=RiffDate(-(2**31)),
            payload=b"\x00\xff",
            embedding=(0.0, 1.5, -2.25, 0.5),
        )
        encoded = encode_record(value)
        self.assertEqual(encoded["signed"], {"kind": "i64", "value": -(2**63)})
        self.assertEqual(encoded["unsigned"], {"kind": "u64", "value": 2**64 - 1})
        self.assertNotIn("float", json.dumps(encoded))
        self.assertEqual(
            encoded["embedding"],
            {"kind": "vector", "components": [0.0, 1.5, -2.25, 0.5]},
        )
        for field in encoded.values():
            _native.validate_bridge_value(json.dumps(field))

    def test_response_decoder_preserves_exact_special_values(self) -> None:
        value = decode_record(
            Values,
            {
                "signed": -(2**63),
                "unsigned": 2**64 - 1,
                "identifier": {
                    "$riffdb": "uuid",
                    "value": "018f47f0-6dc7-7000-8000-000000000001",
                },
                "amount": {"$riffdb": "decimal", "coefficient": "ff", "scale": 2},
                "money": {
                    "$riffdb": "money",
                    "currency": "USD",
                    "amount": {"$riffdb": "decimal", "coefficient": "01", "scale": 2},
                },
                "when": {"$riffdb": "timestamp", "seconds": 1, "nanos": 2},
                "day": {"$riffdb": "date", "value": 3},
                "payload": {"$riffdb": "bytes", "value": "00ff"},
                "embedding": {
                    "$riffdb": "vector",
                    "components": [0.0, 1.5, -2.25, 0.5],
                },
            },
        )
        self.assertEqual(value.amount, Decimal("-0.01"))
        self.assertEqual(value.payload, b"\x00\xff")
        self.assertEqual(value.embedding, (0.0, 1.5, -2.25, 0.5))

        with self.assertRaises(ProtocolError):
            decode_record(
                Values,
                {
                    "signed": 0,
                    "unsigned": 0,
                    "identifier": {"$riffdb": "uuid", "value": str(UUID(int=0))},
                    "amount": {"$riffdb": "decimal", "coefficient": "00", "scale": 0},
                    "money": {
                        "$riffdb": "money",
                        "currency": "USD",
                        "amount": {"$riffdb": "decimal", "coefficient": "00", "scale": 0},
                    },
                    "when": {"$riffdb": "timestamp", "seconds": 0, "nanos": 0},
                    "day": {"$riffdb": "date", "value": 0},
                    "payload": {"$riffdb": "bytes", "value": ""},
                    "embedding": {"$riffdb": "vector", "components": [1.0]},
                },
            )

    def test_reactive_parameters_pin_decimal_and_enum_identity(self) -> None:
        encoded = encode_reactive_record(
            ReactiveParameters(amount=Decimal("12.30"), state=ReactiveState.OPEN),
            {
                "amount": {"kind": "decimal", "precision": 8, "scale": 2},
                "state": {
                    "kind": "enum",
                    "type_id": 4,
                    "variants": {"Open": 9},
                },
            },
        )
        self.assertEqual(encoded["amount"]["precision"], 8)
        self.assertEqual(encoded["state"]["type_id"], 4)
        self.assertEqual(encoded["state"]["variant_id"], 9)

        with self.assertRaises(InvalidInput):
            encode_reactive_record(
                ReactiveParameters(amount=Decimal("12.3"), state=ReactiveState.OPEN),
                {
                    "amount": {"kind": "decimal", "precision": 8, "scale": 2},
                    "state": {
                        "kind": "enum",
                        "type_id": 4,
                        "variants": {"Open": 9},
                    },
                },
            )

    def test_public_conversion_failures_are_closed(self) -> None:
        with self.assertRaises(InvalidInput):
            encode_record(object())
        with self.assertRaises(ProtocolError):
            decode_record(Values, {"submitted_secret": "must-not-escape"})
        with self.assertRaises(ProtocolError):
            decode_variant({"Expected": Values}, {"outcome": "PeerSupplied"})

        with self.assertRaises(InvalidInput):
            BearerCredential("submitted-secret")
        with self.assertRaises(InvalidInput):
            RiffDate(-(2**31)).to_date()
        with self.assertRaises(InvalidInput):
            Money("USD", "1.00")  # type: ignore[arg-type]
        with self.assertRaises(InvalidInput):
            Timestamp("0", 0)  # type: ignore[arg-type]
        with self.assertRaises(InvalidInput):
            AttemptBudget(True)
        invalid_metadata = CallMetadata().with_database(DatabaseAlias("NOT_CANONICAL"))
        with self.assertRaises(InvalidInput):
            SyncApplicationTransport.connect_uri("http://127.0.0.1:1", invalid_metadata)
        with self.assertRaises(InvalidInput):
            VerifiedTlsConfig("https://127.0.0.1:7443", "/ca.pem", "127.0.0.1", 17, 64)

    def test_credentials_are_redacted_and_non_pickleable(self) -> None:
        credential = BearerCredential("A" * 43)
        self.assertNotIn("A" * 43, repr(credential))
        with self.assertRaises(TypeError):
            pickle.dumps(credential)

    def test_bounds_and_malformed_bridge_values_fail_closed(self) -> None:
        with self.assertRaises(InvalidInput):
            AttemptBudget(0)
        with self.assertRaises(InvalidInput):
            Timestamp(0, 1_000_000_000)
        with self.assertRaises(_native.NativeError) as raised:
            _native.validate_bridge_value('{"kind":"unknown","value":"do-not-echo"}')
        self.assertNotIn("do-not-echo", str(raised.exception))

    def test_native_panic_text_is_closed_without_swallowing_cancellation(self) -> None:
        panic_type = type(
            "PanicException",
            (BaseException,),
            {"__module__": "pyo3_runtime"},
        )
        translated = _translate_native(panic_type("native-secret"))
        self.assertIsInstance(translated, ProtocolError)
        self.assertNotIn("native-secret", str(translated))

        cancellation = KeyboardInterrupt("cancelled")
        with self.assertRaises(KeyboardInterrupt) as raised:
            _translate_native(cancellation)
        self.assertIs(raised.exception, cancellation)

    # req: DRV-001, DRV-012, PYD-002
    def test_recovery_refusals_are_typed_and_name_their_remedy(self) -> None:
        from riffdb_application import OutcomeRecoveryUnsupported, OutcomeUnknown

        unsupported = _translate_native(
            _native.NativeError("outcome_recovery_unsupported", ""), mutating=True
        )
        self.assertIs(type(unsupported), OutcomeRecoveryUnsupported)
        # The outcome is still unknown, so existing handlers keep working.
        self.assertIsInstance(unsupported, OutcomeUnknown)
        self.assertIn("upgrade the server", str(unsupported))

    # req: DRV-012
    def test_checked_public_storage_failure_remains_typed_and_retryable(self) -> None:
        encoded = json.dumps(
            {
                "code": "RDB-STORAGE-0101",
                "message": "authoritative storage is temporarily unavailable",
                "category": "storage",
                "recovery_action": "retry",
                "operation": "ApplicationRequest",
                "contract_lineage": None,
                "contract_version": None,
                "operation_symbol": None,
                "symbol_path": [],
                "source_span": None,
                "fixes": ["retry_later"],
                "trace_id": None,
                "incident_id": None,
            }
        )
        translated = _translate_native(_native.NativeError("application", encoded))
        self.assertIsInstance(translated, RiffDbApplicationError)
        assert isinstance(translated, RiffDbApplicationError)
        self.assertEqual(translated.details.code, ApplicationErrorCode.STORAGE_UNAVAILABLE)
        self.assertEqual(translated.details.recovery_action, "retry")

    # req: RAP-007
    def test_native_error_preserves_the_closed_execution_resource(self) -> None:
        envelope = {
            "code": "RDB-COMMAND-0102",
            "message": "hidden work ceiling reached",
            "category": "execution",
            "recovery_action": "correct_request",
            "operation": "ExecuteQuery",
            "symbol_path": [],
            "fixes": [],
            "resource": "hidden work ceiling",
        }
        translated = _translate_native(_native.NativeError("application", json.dumps(envelope)))
        self.assertIsInstance(translated, RiffDbApplicationError)
        assert isinstance(translated, RiffDbApplicationError)
        self.assertEqual(getattr(translated.details, "resource", None), "hidden work ceiling")
        for invalid in (
            dict(envelope, resource="unregistered"),
            dict(envelope, code="RDB-INPUT-0101"),
        ):
            translated = _translate_native(_native.NativeError("application", json.dumps(invalid)))
            self.assertIsInstance(translated, ProtocolError)

    # req: DRV-001, DRV-012, DRV-015, PYD-002
    def test_every_registry_application_error_code_translates_as_typed_application_error(
        self,
    ) -> None:
        from pathlib import Path

        registry_tsv = (
            Path(__file__).resolve().parents[4]
            / "fixtures"
            / "application-errors"
            / "registry-v1.tsv"
        )
        lines = registry_tsv.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(lines[0], "code\tcategory\trecovery_action\tfixes\tmessage")
        expected_codes: list[str] = []
        for row in lines[1:]:
            code, category, recovery_action, fixes_raw, message = row.split("\t")
            expected_codes.append(code)
            fixes = [fix for fix in fixes_raw.split(",") if fix]
            encoded = json.dumps(
                {
                    "code": code,
                    "message": message,
                    "category": category,
                    "recovery_action": recovery_action,
                    "operation": "ExecuteCommand",
                    "contract_lineage": None,
                    "contract_version": None,
                    "operation_symbol": None,
                    "symbol_path": [],
                    "source_span": None,
                    "fixes": fixes,
                    "trace_id": None,
                    "incident_id": None,
                }
            )
            translated = _translate_native(_native.NativeError("application", encoded))
            self.assertIsInstance(
                translated,
                RiffDbApplicationError,
                f"{code} translated to {type(translated).__name__}: {translated}",
            )
            assert isinstance(translated, RiffDbApplicationError)
            self.assertEqual(translated.details.code.value, code)
            self.assertEqual(translated.details.category, category)
            self.assertEqual(translated.details.recovery_action, recovery_action)
            self.assertEqual(translated.details.fixes, tuple(fixes))
        self.assertEqual(
            [member.value for member in ApplicationErrorCode],
            expected_codes,
        )

    def test_generated_batch_concurrency_accepts_384_and_rejects_385(self) -> None:
        _validate_batch([object()], CommandBatchOptions(384))
        with self.assertRaises(InvalidInput):
            _validate_batch([object()], CommandBatchOptions(385))

    def test_38_digit_decimal_and_money_decode_without_context_rounding(self) -> None:
        from decimal import localcontext

        from riffdb_application._binding import _signed_bytes

        exact_38 = Decimal("999999999999999999999999999999999999.99")
        coeff = int("9" * 38)
        coeff_hex = _signed_bytes(coeff).hex()
        with localcontext() as ctx:
            ctx.prec = 28
            decoded = decode_record(
                Values,
                {
                    "signed": 1,
                    "unsigned": 2,
                    "identifier": {
                        "$riffdb": "uuid",
                        "value": "018f47f0-6dc7-7000-8000-000000000001",
                    },
                    "amount": {"$riffdb": "decimal", "coefficient": coeff_hex, "scale": 2},
                    "money": {
                        "$riffdb": "money",
                        "currency": "USD",
                        "amount": {"$riffdb": "decimal", "coefficient": coeff_hex, "scale": 2},
                    },
                    "when": {"$riffdb": "timestamp", "seconds": 1, "nanos": 2},
                    "day": {"$riffdb": "date", "value": 3},
                    "payload": {"$riffdb": "bytes", "value": "00"},
                    "embedding": {
                        "$riffdb": "vector",
                        "components": [0.0, 1.0, 2.0, 3.0],
                    },
                },
            )
        self.assertEqual(str(decoded.amount), "999999999999999999999999999999999999.99")
        self.assertEqual(decoded.amount, exact_38)
        self.assertEqual(decoded.money.amount, exact_38)

    def test_extreme_exponent_decimal_encoding_fails_closed_immediately(self) -> None:
        with self.assertRaises(InvalidInput):
            encode_value(Decimal("1e1000000000"), Decimal)
        with self.assertRaises(InvalidInput):
            encode_value(Decimal("1e-1000000000"), Decimal)
        with self.assertRaises(InvalidInput):
            encode_value(Decimal("0e-100"), Decimal)

    def test_nested_record_with_outcome_field_decodes_without_stripping_field(self) -> None:
        from dataclasses import field

        @dataclass(frozen=True, slots=True)
        class VariantWithNestedOutcome:
            row: NestedOutcomeRecord
            outcome: str = field(init=False, default="Found")

        nested = decode_record(NestedOutcomeRecord, {"outcome": "approved", "count": 7})
        self.assertEqual(nested, NestedOutcomeRecord(outcome="approved", count=7))

        variant = decode_variant(
            {"Found": VariantWithNestedOutcome},
            {"outcome": "Found", "row": {"outcome": "approved", "count": 7}},
        )
        self.assertEqual(variant.row, NestedOutcomeRecord(outcome="approved", count=7))
        with self.assertRaises(ProtocolError):
            decode_record(
                Values,
                {
                    "outcome": "unexpected",
                    "signed": 1,
                    "unsigned": 2,
                    "identifier": {
                        "$riffdb": "uuid",
                        "value": "018f47f0-6dc7-7000-8000-000000000001",
                    },
                    "amount": {"$riffdb": "decimal", "coefficient": "01", "scale": 2},
                    "money": {
                        "$riffdb": "money",
                        "currency": "USD",
                        "amount": {"$riffdb": "decimal", "coefficient": "01", "scale": 2},
                    },
                    "when": {"$riffdb": "timestamp", "seconds": 1, "nanos": 2},
                    "day": {"$riffdb": "date", "value": 3},
                    "payload": {"$riffdb": "bytes", "value": "00"},
                    "embedding": {
                        "$riffdb": "vector",
                        "components": [0.0, 1.0, 2.0, 3.0],
                    },
                },
            )

    # req: DRV-005, DRV-007, DRV-008, DX-004, DX-046
    def test_call_metadata_and_transport_resolve_bound_tenant(self) -> None:
        import os
        from riffdb_application import _resolve_client_env

        credential = BearerCredential("A" * 43)
        previous = os.environ.get("RIFFDB_TENANT")
        try:
            os.environ["RIFFDB_TENANT"] = "dev-tenant"
            metadata = CallMetadata.authenticated(credential)
            self.assertEqual(metadata.tenant, "dev-tenant")
            overridden = metadata.with_tenant("acme-prod")
            self.assertEqual(overridden.tenant, "acme-prod")
            sync_transport = SyncApplicationTransport(object())  # type: ignore[arg-type]
            self.assertEqual(sync_transport.tenant, "dev-tenant")
            with self.assertRaises(InvalidInput):
                metadata.with_tenant("bad tenant")

            os.environ["RIFFDB_LANGGRAPH_ENDPOINT"] = "https://127.0.0.1:7443"
            os.environ["RIFFDB_LANGGRAPH_DATABASE"] = "langgraph"
            os.environ["RIFFDB_LANGGRAPH_TLS_TRUST_ROOT"] = "/etc/riffdb/ca.pem"
            endpoint, tls_cfg, env_meta = _resolve_client_env(
                "RIFFDB_LANGGRAPH", credential=credential
            )
            self.assertEqual(endpoint, "https://127.0.0.1:7443")
            assert tls_cfg is not None
            self.assertEqual(tls_cfg.trust_root, "/etc/riffdb/ca.pem")
            self.assertEqual(env_meta.database, DatabaseAlias("langgraph"))
        finally:
            os.environ.pop("RIFFDB_LANGGRAPH_ENDPOINT", None)
            os.environ.pop("RIFFDB_LANGGRAPH_DATABASE", None)
            os.environ.pop("RIFFDB_LANGGRAPH_TLS_TRUST_ROOT", None)
            if previous is None:
                os.environ.pop("RIFFDB_TENANT", None)
            else:
                os.environ["RIFFDB_TENANT"] = previous

    # req: GEN-001, GEN-004
    def test_wire_field_metadata_preserves_camel_case_wire_names_on_encode_and_decode(self) -> None:
        uid = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c998")
        encoded = encode_record(CamelFindItemsParams(org_id=uid, item_limit=10))
        self.assertEqual(
            encoded,
            {
                "orgId": {"kind": "uuid", "value": str(uid)},
                "itemLimit": {"kind": "u64", "value": 10},
            },
        )
        decoded = decode_variant(
            {"Found": CamelFindItemsFound},
            {
                "outcome": "Found",
                "itemRows": [
                    {
                        "itemId": {"$riffdb": "uuid", "value": str(uid)},
                        "itemTitle": "Launch plan",
                    }
                ],
            },
        )
        self.assertEqual(
            decoded,
            CamelFindItemsFound(item_rows=(CamelItemRow(item_id=uid, item_title="Launch plan"),)),
        )
        with self.assertRaises(ProtocolError):
            decode_variant(
                {"Found": CamelFindItemsFound},
                {
                    "outcome": "Found",
                    "item_rows": [],
                },
            )

    # req: DRV-001, DRV-005, DRV-012
    def test_call_metadata_validates_role_and_driver_socket_rejects_relative_paths(self) -> None:
        metadata = CallMetadata(database=DatabaseAlias("default"), role="writer")
        self.assertEqual(metadata.database, DatabaseAlias("default"))
        self.assertEqual(metadata.role, "writer")
        with self.assertRaises(InvalidInput):
            CallMetadata(role="")
        with self.assertRaises(InvalidInput):
            CallMetadata(role="bad role")
        with self.assertRaises(InvalidInput):
            SyncApplicationTransport.connect_driver_socket("relative/driver.sock", metadata=metadata)


class AsyncRuntimeTests(unittest.IsolatedAsyncioTestCase):
    # req: CON-005, CON-008
    async def test_a_pulled_batch_is_acknowledged_in_one_call_answered_per_lease(self) -> None:
        from riffdb_application import EventAcknowledgement, InvalidInput, ProtocolError

        class NativeClient:
            requests: list[dict[str, object]] = []

            async def acknowledge_events(self, request: str) -> str:
                decoded = json.loads(request)
                self.requests.append(decoded)
                leases = decoded["leases"]
                return json.dumps(
                    {
                        "acknowledgements": [
                            {
                                "event_id": lease["event_id"],
                                "result": "applied" if index == 0 else "already_resolved",
                            }
                            for index, lease in enumerate(leases)
                        ][: 1 if decoded["consumer_name"] == "short" else None]
                    }
                )

        native = NativeClient()
        transport = AsyncApplicationTransport(native)  # type: ignore[arg-type]
        identity = {
            "reactive_module_hash": "11" * 32,
            "operation_name": "TicketEvents",
            "parameters": {},
            "consumer_name": "worker",
        }
        leases = [
            {"event_id": "7:0", "lease_token": "aa" * 32},
            {"event_id": "7:1", "lease_token": "bb" * 32},
        ]

        answers = await transport._acknowledge_events(
            **identity, leases=leases, history_incarnation=3
        )

        self.assertEqual(
            answers,
            (
                EventAcknowledgement(event_id="7:0", result="applied"),
                EventAcknowledgement(event_id="7:1", result="already_resolved"),
            ),
        )
        self.assertEqual(len(native.requests), 1)
        self.assertEqual(native.requests[0]["leases"], leases)
        self.assertEqual(native.requests[0]["history_incarnation"], 3)
        self.assertEqual(
            await transport._acknowledge_event(
                **identity, event_id="7:0", lease_token="aa" * 32, history_incarnation=3
            ),
            "applied",
        )
        self.assertEqual(native.requests[1]["leases"], leases[:1])
        with self.assertRaises(InvalidInput):
            await transport._acknowledge_events(**identity, leases=[], history_incarnation=3)
        with self.assertRaises(InvalidInput):
            await transport._acknowledge_events(
                **identity, leases=[leases[0]] * 65, history_incarnation=3
            )
        with self.assertRaises(ProtocolError):
            await transport._acknowledge_events(
                **{**identity, "consumer_name": "short"}, leases=leases, history_incarnation=3
            )
        self.assertEqual(len(native.requests), 3)

    async def test_event_batch_preserves_empty_bounded_pull_and_uses_zero_wait(self) -> None:
        class NativeClient:
            request: dict[str, object] | None = None

            async def consume_event_stream(self, request: str) -> str:
                self.request = json.loads(request)
                return json.dumps(
                    {
                        "events": [],
                        "status": {"history_incarnation": 1},
                        "wait_timed_out": False,
                        "disposition": "ready",
                    }
                )

        native = NativeClient()
        transport = AsyncApplicationTransport(native)  # type: ignore[arg-type]

        batch = await transport._consume_event_batch(
            reactive_module_hash="11" * 32,
            operation_name="TicketEvents",
            parameters={},
            consumer_name="worker",
        )

        self.assertEqual(batch["events"], [])
        self.assertEqual(batch["disposition"], "ready")
        assert native.request is not None
        self.assertEqual(native.request["maximum_wait_nanos"], 0)

    def test_batch_checkpoint_advances_only_across_contiguous_successful_prefix(self) -> None:
        from riffdb_application import CommandBatchItem, _report_batch

        ok_0 = CommandBatchItem(index=0, result="ok0", error=None)
        err_1 = CommandBatchItem(index=1, result=None, error=RuntimeError("boom"))
        ok_2 = CommandBatchItem(index=2, result="ok2", error=None)

        progress_checkpoints: list[int] = []
        final_checkpoint = _report_batch(
            [ok_0, err_1, ok_2],
            0,
            3,
            lambda p: progress_checkpoints.append(p.checkpoint),
        )
        self.assertEqual(final_checkpoint, 1)
        self.assertEqual(progress_checkpoints, [1, 1, 1])

        first_failed = _report_batch([err_1, ok_2], 1, 3, None)
        self.assertEqual(first_failed, 1)

        all_ok = _report_batch([ok_0, CommandBatchItem(index=1, result="ok1", error=None), ok_2], 0, 3, None)
        self.assertEqual(all_ok, 3)

    def test_native_panic_maps_to_outcome_unknown_for_mutating_commands(self) -> None:
        from riffdb_application import OutcomeUnknown, ProtocolError, _translate_native

        class FakePanic(BaseException):
            pass

        FakePanic.__module__ = "pyo3_runtime"
        FakePanic.__name__ = "PanicException"

        self.assertIsInstance(_translate_native(FakePanic("boom")), ProtocolError)
        self.assertIsInstance(
            _translate_native(FakePanic("boom"), mutating=True),
            OutcomeUnknown,
        )
        self.assertIsInstance(
            _translate_native(RuntimeError("unexpected"), mutating=True),
            OutcomeUnknown,
        )

    # req: RAP-007, DRV-001, CTX-005
    def test_a_sibling_reaction_under_a_held_key_is_complete_and_acknowledged(self) -> None:
        import asyncio
        import importlib.util
        import json
        from pathlib import Path
        from uuid import UUID

        from riffdb_application import (
            ApplicationErrorCode,
            ApplicationErrorDetails,
            ProtocolError,
            RiffDbApplicationError,
            TypedCommandResult,
            _native,
            _translate_native,
        )

        valid_payload = json.dumps(
            {
                "code": "RDB-COMMAND-0101",
                "message": "idempotency key was reused with different command input",
                "category": "idempotency",
                "recovery_action": "correct_request",
                "operation": "ExecuteCommand",
                "symbol_path": [],
                "fixes": ["correct_input"],
                "idempotency_diagnostic": "key_held_by_another_capability",
            }
        )
        translated = _translate_native(_native.NativeError("application", valid_payload))
        self.assertIsInstance(translated, RiffDbApplicationError)
        assert isinstance(translated, RiffDbApplicationError)
        self.assertEqual(translated.details.code, ApplicationErrorCode.IDEMPOTENCY_KEY_REUSE)
        self.assertEqual(
            translated.details.idempotency_diagnostic,
            "key_held_by_another_capability",
        )
        self.assertIn("[diagnostic: key_held_by_another_capability]", str(translated))

        unknown_diag = json.dumps(
            {
                "code": "RDB-COMMAND-0101",
                "message": "idempotency key was reused with different command input",
                "category": "idempotency",
                "recovery_action": "correct_request",
                "operation": "ExecuteCommand",
                "symbol_path": [],
                "fixes": ["correct_input"],
                "idempotency_diagnostic": "not_a_real_diagnostic",
            }
        )
        self.assertIsInstance(
            _translate_native(_native.NativeError("application", unknown_diag)),
            ProtocolError,
        )

        wrong_code = json.dumps(
            {
                "code": "RDB-INPUT-0101",
                "message": "application input is invalid",
                "category": "input",
                "recovery_action": "correct_request",
                "operation": "ExecuteCommand",
                "symbol_path": [],
                "fixes": ["correct_input"],
                "idempotency_diagnostic": "key_held_by_another_capability",
            }
        )
        self.assertIsInstance(
            _translate_native(_native.NativeError("application", wrong_code)),
            ProtocolError,
        )

        repo_root = Path(__file__).resolve().parents[4]
        client_path = repo_root / "examples/ticketdesk/generated/python/client.py"
        spec = importlib.util.spec_from_file_location("ticketdesk_reactive_test", client_path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        import sys
        sys.modules[spec.name] = module
        self.addCleanup(sys.modules.pop, spec.name, None)
        spec.loader.exec_module(module)

        comment_id = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c991")
        org_id = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c998")
        ticket_id = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c992")
        author_id = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c993")

        class FakeTransport:
            def __init__(self) -> None:
                self.mode = "sibling"
                self.calls: list[str] = []

            async def _execute_contextual_reaction(self, **_kwargs: object) -> object:
                self.calls.append("react")
                if self.mode == "sibling":
                    raise RiffDbApplicationError(
                        ApplicationErrorDetails(
                            code=ApplicationErrorCode.IDEMPOTENCY_KEY_REUSE,
                            message="idempotency key was reused with different command input",
                            category="idempotency",
                            recovery_action="correct_request",
                            operation="ExecuteCommand",
                            contract_lineage=None,
                            contract_version=None,
                            operation_symbol="CreateComment",
                            symbol_path=(),
                            source_span=None,
                            fixes=("correct_input",),
                            trace_id=None,
                            incident_id=None,
                            idempotency_diagnostic="key_held_by_another_capability",
                        )
                    )
                return TypedCommandResult(
                    {"outcome": "CommentExists", "comment_id": {"$riffdb": "uuid", "value": str(comment_id)}},
                    9,
                    module.CONTRACT_VERSION,
                    module.CREATE_COMMENT_PLAN_HASH,
                    True,
                    "riffdb://outcomes/comment/9",
                )

            async def _acknowledge_contextual_item(self, **_kwargs: object) -> str:
                self.calls.append("ack")
                return "applied"

        transport = FakeTransport()
        client = module.AsyncTicketDeskReactiveClient(transport)
        params = module.TriageTicketParams(organization_id=org_id)
        event = module.TicketEventsTicketCreated(
            assignee_id=author_id,
            organization_id=org_id,
            project_id=UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c994"),
            ticket_id=ticket_id,
            reporter_id=author_id,
            status=module.TicketStatus.OPEN,
            title="Ticket for contextual reaction",
        )
        item = module.TriageTicketItem(
            event=event,
            event_id="12:0",
            attempt=2,
            lease_token="bGVhc2U=",
            expires_at={"seconds": 1700000060, "nanos": 0},
            history_incarnation=1,
            context_head=12,
            hydrations=(),
            available_reactions=(
                module.TriageTicketReaction(
                    name="comment",
                    command_name="CreateComment",
                    command_id=1,
                    causation_token="dG9rZW4=",
                ),
            ),
        )
        cmd_input = module.CreateCommentInput(
            idempotency_key="react-1",
            organization_id=org_id,
            comment_id=comment_id,
            ticket_id=ticket_id,
            author_id=author_id,
            body="triage note",
        )

        async def exercise() -> None:
            with self.assertRaises(RiffDbApplicationError) as ctx:
                await client.react_comment(params, "triage-worker", item, cmd_input)
            self.assertEqual(ctx.exception.details.code, ApplicationErrorCode.IDEMPOTENCY_KEY_REUSE)
            self.assertEqual(
                ctx.exception.details.idempotency_diagnostic,
                "key_held_by_another_capability",
            )
            self.assertEqual(transport.calls, ["react", "ack"])

            transport.calls.clear()
            transport.mode = "rotated"
            replayed = await client.react_comment(params, "triage-worker", item, cmd_input)
            self.assertTrue(replayed.replayed)
            self.assertEqual(transport.calls, ["react"])

        asyncio.run(exercise())


@dataclass(frozen=True, slots=True, kw_only=True)
class PatchTodoInput:
    due_date: Patch[RiffDate]
    notes: Patch[str]


class PatchInputTests(unittest.TestCase):
    def test_patch_keep_clear_set_encoding_and_validation(self) -> None:
        encoded = encode_record(
            PatchTodoInput(
                due_date=Patch.set(RiffDate(20909)),
                notes=Patch.clear(),
            )
        )
        self.assertEqual(
            encoded,
            {
                "due_date": {
                    "kind": "record",
                    "value": {
                        "op": {"kind": "string", "value": "set"},
                        "value": {"kind": "date", "value": 20909},
                    },
                },
                "notes": {
                    "kind": "record",
                    "value": {
                        "op": {"kind": "string", "value": "clear"},
                    },
                },
            },
        )
        kept = encode_record(PatchTodoInput(due_date=Patch.keep(), notes=Patch.keep()))
        self.assertEqual(
            kept["due_date"],
            {"kind": "record", "value": {"op": {"kind": "string", "value": "keep"}}},
        )
        with self.assertRaises(InvalidInput):
            Patch("keep", RiffDate(1))  # type: ignore[arg-type]
        with self.assertRaises(InvalidInput):
            Patch.set(None)  # type: ignore[arg-type]
        with self.assertRaises(InvalidInput):
            encode_value("not-a-patch", Patch[str])

    def test_patch_from_nullable_and_from_json(self) -> None:
        from riffdb_application import PATCH_MISSING

        self.assertEqual(Patch.from_nullable(PATCH_MISSING), Patch.keep())
        self.assertEqual(Patch.from_nullable(None), Patch.clear())
        self.assertEqual(Patch.from_nullable(""), Patch.set(""))
        self.assertEqual(Patch.from_nullable(0), Patch.set(0))
        sentinel = object()
        self.assertEqual(Patch.from_nullable(sentinel, missing=sentinel), Patch.keep())

        self.assertEqual(Patch.from_json({"op": "keep"}), Patch.keep())
        self.assertEqual(Patch.from_json({"op": "clear"}), Patch.clear())
        self.assertEqual(
            Patch.from_json({"op": "set", "value": 20909}, lambda raw: RiffDate(int(raw))),  # type: ignore[arg-type]
            Patch.set(RiffDate(20909)),
        )
        for bad in (
            None,
            "keep",
            {},
            {"op": "keep", "value": 1},
            {"op": "clear", "extra": True},
            {"op": "set"},
            {"op": "set", "value": None},
            {"op": "set", "value": "x", "extra": 1},
            {"op": "bogus"},
        ):
            with self.assertRaises(InvalidInput):
                Patch.from_json(bad)
