# req: DRV-001, DRV-005, DRV-012
"""Driver-socket transport behaviour against a scripted local peer.

Every exchange is driven by explicit frames on a blocking peer thread; socket
timeouts only bound a hung test and never order events.
"""

from __future__ import annotations

import importlib.util
import json
import socket
import struct
import sys
import tempfile
import threading
import tomllib
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from uuid import UUID

from riffdb_application import (
    AsyncApplicationTransport,
    AttemptBudget,
    CallMetadata,
    DatabaseAlias,
    InvalidInput,
    OutcomeUnknown,
    ProtocolError,
    QueryOptions,
    SyncApplicationTransport,
    UnsupportedTransportOperation,
)

_RUNTIME_ROOT = Path(__file__).resolve().parents[1]
_DRIVER_IDENTITY = "riffdb-driverd/" + tomllib.loads(
    (_RUNTIME_ROOT / "pyproject.toml").read_text(encoding="utf-8")
)["project"]["version"]
_HANG_BOUND_SECONDS = 10.0
_METADATA = CallMetadata(database=DatabaseAlias("default"), role="writer")


def _read_frame(conn: socket.socket) -> dict[str, object] | None:
    prefix = _read_exact(conn, 4)
    if prefix is None:
        return None
    (length,) = struct.unpack(">I", prefix)
    body = _read_exact(conn, length)
    if body is None:
        raise AssertionError("client sent a truncated frame")
    value = json.loads(body)
    assert isinstance(value, dict)
    return value


def _read_exact(conn: socket.socket, length: int) -> bytes | None:
    data = b""
    while len(data) < length:
        chunk = conn.recv(length - len(data))
        if not chunk:
            if data:
                raise AssertionError("client closed mid-frame")
            return None
        data += chunk
    return data


def _write_frame(conn: socket.socket, value: dict[str, object]) -> None:
    body = json.dumps(value, separators=(",", ":")).encode()
    conn.sendall(struct.pack(">I", len(body)) + body)


def _driver_error(request_id: str | None) -> dict[str, object]:
    return {
        "type": "error",
        "request_id": request_id,
        "code": "RDB-INPUT-0101",
        "category": "input",
        "operation": "OtherCommand",
        "symbol_path": [],
        "contract_lineage": None,
        "contract_version": None,
        "trace_id": None,
        "incident_id": None,
        "message": "application input is invalid",
        "retryability": "not_retryable",
        "recovery_action": "correct_request",
        "outcome_uncertain": False,
    }


class _ScriptedDriver:
    """One local peer that runs ``script`` on a thread and records failures."""

    def __init__(self, script: Callable[[_ScriptedDriver], None]) -> None:
        self._directory = tempfile.TemporaryDirectory()
        self.path = str(Path(self._directory.name) / "driver.sock")
        self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._listener.bind(self.path)
        self._listener.listen(4)
        self._listener.settimeout(_HANG_BOUND_SECONDS)
        self._failure: BaseException | None = None
        self._thread = threading.Thread(target=self._run, args=(script,), daemon=True)
        self._thread.start()

    def _run(self, script: Callable[[_ScriptedDriver], None]) -> None:
        try:
            script(self)
        except BaseException as error:  # surfaced by finish()
            self._failure = error

    def accept(self) -> socket.socket:
        conn, _ = self._listener.accept()
        conn.settimeout(_HANG_BOUND_SECONDS)
        return conn

    def accept_verified(self) -> socket.socket:
        conn = self.accept()
        handshake = _read_frame(conn)
        assert handshake is not None and handshake["type"] == "handshake"
        _write_frame(
            conn,
            {
                "type": "handshake",
                "request_id": handshake["request_id"],
                "protocol_version": handshake["protocol_version"],
                "driver_identity": _DRIVER_IDENTITY,
                "application_manifest_hash": "a" * 64,
                "operation_catalog_hash": "b" * 64,
                "contract_lineage": handshake["contract_lineage"],
                "contract_version": handshake["contract_version"],
                "contract_bundle_hash": handshake["contract_bundle_hash"] or "c" * 64,
                "database": "default",
                "role": "writer",
                "role_definition_hash": "d" * 64,
                "remote_identity_hash": "e" * 64,
            },
        )
        return conn

    @staticmethod
    def read_invoke_id(conn: socket.socket) -> str:
        invoke = _read_frame(conn)
        assert invoke is not None and invoke["type"] == "invoke"
        request_id = invoke["request_id"]
        assert isinstance(request_id, str)
        return request_id

    @staticmethod
    def assert_discarded(conn: socket.socket) -> None:
        """The client closes the stream instead of sending another request."""
        assert _read_frame(conn) is None, "client reused a stream after a failed reply"
        conn.close()

    def finish(self) -> None:
        self._thread.join(_HANG_BOUND_SECONDS)
        self._listener.close()
        self._directory.cleanup()
        if self._thread.is_alive():
            raise AssertionError("scripted driver peer did not finish")
        if self._failure is not None:
            raise self._failure


def _create_order(transport: SyncApplicationTransport) -> object:
    return transport._execute_command(
        contract_lineage="orders",
        contract_version=1,
        command_name="CreateOrder",
        plan_hash="1" * 64,
        input={"name": {"kind": "string", "value": "widget"}},
        attempts=AttemptBudget(1),
    )


class DriverSocketCommandUncertaintyTests(unittest.TestCase):
    def test_command_request_names_no_idempotency_binding(self) -> None:
        # The server derives the outcome key from the request itself, so the
        # driver accepts no binding from the module: a request that names one
        # is refused before anything is sent.
        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept()
            assert _read_frame(conn) is None, "a bound request reached the driver"
            conn.close()

        peer = _ScriptedDriver(script)
        transport = SyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        try:
            with self.assertRaises(InvalidInput) as raised:
                transport._execute_command(
                    contract_lineage="orders",
                    contract_version=1,
                    command_name="CreateOrder",
                    plan_hash="1" * 64,
                    input={"name": {"kind": "string", "value": "widget"}},
                    attempts=AttemptBudget(1),
                    idempotency_input="name",
                )
            self.assertIs(type(raised.exception), InvalidInput)
        finally:
            transport.close()
            peer.finish()

    def test_unrelated_error_reply_leaves_the_command_outcome_unknown(self) -> None:
        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept_verified()
            peer.read_invoke_id(conn)
            _write_frame(conn, _driver_error("unrelated-request"))
            peer.assert_discarded(conn)

        peer = _ScriptedDriver(script)
        transport = SyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        try:
            with self.assertRaises(OutcomeUnknown):
                _create_order(transport)
        finally:
            transport.close()
            peer.finish()

    def test_unpresentable_correlated_command_result_leaves_the_outcome_unknown(self) -> None:
        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept_verified()
            request_id = peer.read_invoke_id(conn)
            _write_frame(
                conn,
                {
                    "type": "result",
                    "request_id": request_id,
                    "value": {"type": "string", "value": "not-a-record"},
                    "application_head": 9,
                    "cursor": None,
                    "replayed": False,
                },
            )
            assert _read_frame(conn) is None
            conn.close()

        peer = _ScriptedDriver(script)
        transport = SyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        try:
            with self.assertRaises(OutcomeUnknown):
                _create_order(transport)
        finally:
            transport.close()
            peer.finish()

    def test_malformed_reply_to_a_query_stays_a_protocol_error(self) -> None:
        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept_verified()
            peer.read_invoke_id(conn)
            conn.sendall(b"\x00\x00\x00\x02{}")
            peer.assert_discarded(conn)

        peer = _ScriptedDriver(script)
        transport = SyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        try:
            with self.assertRaises(ProtocolError):
                transport._execute_named_query(
                    contract_lineage="orders",
                    contract_version=1,
                    contract_bundle_hash="c" * 64,
                    module_hash="2" * 64,
                    query_name="GetOrder",
                    plan_hash="3" * 64,
                    parameters={},
                    options=QueryOptions(),
                )
        finally:
            transport.close()
            peer.finish()

    # req: DRV-001, DRV-012, DRV-015, PYD-002
    def test_replication_and_projected_source_errors_decode_as_typed_application_errors(
        self,
    ) -> None:
        from riffdb_application import RiffDbApplicationError

        cases = [
            (
                "RDB-REP-0101",
                "control",
                "operation is unavailable in follower mode",
                "correct_request",
            ),
            (
                "RDB-REP-0102",
                "control",
                "primary is durably fenced",
                "contact_operator",
            ),
            (
                "RDB-PROJECTION-0104",
                "query",
                "nearest query requires a compiler-owned projected source",
                "refresh_contract",
            ),
        ]

        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept_verified()
            for code, category, message, recovery_action in cases:
                request_id = peer.read_invoke_id(conn)
                _write_frame(
                    conn,
                    {
                        "type": "error",
                        "request_id": request_id,
                        "code": code,
                        "category": category,
                        "operation": "GetOrder",
                        "symbol_path": [],
                        "contract_lineage": None,
                        "contract_version": None,
                        "trace_id": None,
                        "incident_id": None,
                        "message": message,
                        "retryability": "not_retryable",
                        "recovery_action": recovery_action,
                        "outcome_uncertain": False,
                    },
                )
            conn.close()

        peer = _ScriptedDriver(script)
        transport = SyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        try:
            for code, category, _message, recovery_action in cases:
                with self.subTest(code):
                    with self.assertRaises(RiffDbApplicationError) as raised:
                        transport._execute_named_query(
                            contract_lineage="orders",
                            contract_version=1,
                            contract_bundle_hash="c" * 64,
                            module_hash="2" * 64,
                            query_name="GetOrder",
                            plan_hash="3" * 64,
                            parameters={},
                            options=QueryOptions(),
                        )
                    self.assertEqual(raised.exception.details.code.value, code)
                    self.assertEqual(raised.exception.details.category, category)
                    self.assertEqual(
                        raised.exception.details.recovery_action, recovery_action
                    )
        finally:
            transport.close()
            peer.finish()


_TICKETDESK_CLIENT = Path(__file__).resolve().parents[2] / "ticketdesk" / "generated.py"
_ROW_POLICY_CLIENT = (
    Path(__file__).resolve().parents[4]
    / "fixtures/adapters/row-policy-conformance/generated/python/client.py"
)


def _load_ticketdesk_client() -> ModuleType:
    return _load_generated_client("ticketdesk_generated", _TICKETDESK_CLIENT)


def _load_generated_client(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class DriverSocketDefaultedParameterTests(unittest.TestCase):
    # req: GEN-004, DRV-008
    def test_omitted_defaulted_limit_stays_off_the_wire(self) -> None:
        ticketdesk = _load_ticketdesk_client()
        inputs: list[object] = []

        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept_verified()
            while (invoke := _read_frame(conn)) is not None:
                assert invoke["type"] == "invoke"
                inputs.append(invoke["input"])
                _write_frame(
                    conn,
                    {
                        "type": "result",
                        "request_id": invoke["request_id"],
                        "value": {
                            "type": "record",
                            "value": {
                                "outcome": {"type": "enum", "value": "Found"},
                                "comments": {"type": "list", "value": []},
                            },
                        },
                        "application_head": 3,
                        "cursor": None,
                        "replayed": False,
                    },
                )
            conn.close()

        peer = _ScriptedDriver(script)
        transport = SyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        organization = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c998")
        ticket = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c999")
        try:
            client = ticketdesk.TicketDeskClient.from_transport(transport)
            client.list_comments(
                ticketdesk.ListCommentsParams(organization_id=organization, ticket_id=ticket)
            )
            client.list_comments(
                ticketdesk.ListCommentsParams(organization_id=organization, ticket_id=ticket, limit=7)
            )
        finally:
            transport.close()
            peer.finish()
        ids = {
            "organization_id": {"type": "uuid", "value": str(organization)},
            "ticket_id": {"type": "uuid", "value": str(ticket)},
        }
        self.assertEqual(inputs[0], ids)
        self.assertEqual(inputs[1], {**ids, "limit": {"type": "u64", "value": "7"}})

    # req: GEN-004, DRV-008
    def test_directly_assigned_optional_command_input_is_omissible(self) -> None:
        # `group_id: optional<uuid>` is assigned directly by `overwrite
        # document.group_id = group_id`; leaving it out sends null.
        generated = _load_generated_client("row_policy_generated", _ROW_POLICY_CLIENT)
        inputs: list[object] = []

        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept_verified()
            while (invoke := _read_frame(conn)) is not None:
                assert invoke["type"] == "invoke"
                inputs.append(invoke["input"])
                _write_frame(
                    conn,
                    {
                        "type": "result",
                        "request_id": invoke["request_id"],
                        "value": {
                            "type": "record",
                            "value": {"outcome": {"type": "enum", "value": "DocumentMissing"}},
                        },
                        "application_head": 5,
                        "cursor": None,
                        "replayed": False,
                    },
                )
            conn.close()

        request = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c990")
        organization = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c998")
        document = UUID("018f0f79-7b5e-7c03-9b12-b16f57a4c999")
        command_input = generated.ChangeDocumentAccessInput(
            request_id=request,
            organization_id=organization,
            document_id=document,
            visibility=generated.Visibility("Private"),
        )
        peer = _ScriptedDriver(script)
        transport = SyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        try:
            client = generated.AdapterRowPolicyConformanceClient.from_transport(transport)
            result = client.change_document_access(command_input)
        finally:
            transport.close()
            peer.finish()
        self.assertEqual(result.outcome.outcome, "DocumentMissing")
        self.assertEqual(len(inputs), 1)
        self.assertEqual(inputs[0]["group_id"], {"type": "null"})  # type: ignore[index]


class DriverSocketReactiveTests(unittest.IsolatedAsyncioTestCase):
    async def test_reactive_operations_are_refused_before_any_request_is_sent(self) -> None:
        received: list[bytes] = []

        def script(peer: _ScriptedDriver) -> None:
            conn = peer.accept()
            while chunk := conn.recv(4096):
                received.append(chunk)
            conn.close()

        peer = _ScriptedDriver(script)
        transport = await AsyncApplicationTransport.connect_driver_socket(peer.path, _METADATA)
        identity = {
            "reactive_module_hash": "11" * 32,
            "operation_name": "TicketEvents",
            "parameters": {},
            "consumer_name": "worker",
        }
        item = SimpleNamespace(event_id="e", lease_token="t", history_incarnation=1)
        calls = {
            "event batch": lambda: transport._consume_event_batch(**identity),
            "event ack": lambda: transport._acknowledge_event(
                **identity, event_id="1:0", lease_token="aa" * 32, history_incarnation=1
            ),
            "event ack batch": lambda: transport._acknowledge_events(
                **identity,
                leases=[{"event_id": "1:0", "lease_token": "aa" * 32}],
                history_incarnation=1,
            ),
            "event seek": lambda: transport._seek_event_consumer(**identity, checkpoint="0"),
            "event status": lambda: transport._event_consumer_status(**identity),
            "contextual next": lambda: transport._consume_contextual_subscription(**identity),
            "contextual ack": lambda: transport._acknowledge_contextual_item(
                **identity, item=item
            ),
            "contextual status": lambda: transport._contextual_subscription_status(**identity),
            "contextual reaction": lambda: transport._execute_contextual_reaction(
                **identity, plan_hash="1" * 64, contract_version=1
            ),
            "live query": lambda: anext(
                transport._watch_named_query(operation_name="OpenTickets", cursor=None)
            ),
        }
        try:
            for label, call in calls.items():
                with self.subTest(label):
                    with self.assertRaises(UnsupportedTransportOperation) as raised:
                        await call()
                    self.assertIn("driver socket", str(raised.exception))
        finally:
            await transport.close()
            peer.finish()
        self.assertEqual(received, [], "a refused reactive call reached the peer")


if __name__ == "__main__":
    unittest.main()
